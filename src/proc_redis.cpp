/*
Copyright (c) 2012-2018 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
/*
 * The commands behind the Redis protocol layer.
 *
 * A Redis command is not always the same as the ssdb command with the same
 * name: a key of Redis has one type, while the types of ssdb live in separate
 * namespaces, and the expire of Redis works for every type. These commands
 * implement the Redis semantics on top of the ssdb operations.
 */
#include "proc_redis.h"
#include "version.h"
#include "net/link_redis.h"
#include "util/thread.h"
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern volatile bool quit;

/* the largest value a string may hold, 512 MB as in redis */
static const int64_t REDIS_STRING_MAX = 512LL * 1024 * 1024;

enum{
	RT_NONE = 0,
	RT_KV,
	RT_HASH,
	RT_ZSET,
	RT_QUEUE
};

static const char* type_name(int type){
	switch(type){
		case RT_KV: return "string";
		case RT_HASH: return "hash";
		case RT_ZSET: return "zset";
		case RT_QUEUE: return "list";
		default: return "none";
	}
}

static void reply_error(Response *resp, const char *msg){
	resp->push_back("client_error");
	if(msg){
		resp->push_back(msg);
	}
}

/* the type of a key, RT_NONE if it does not exist, -1 on error */
static int key_type(SSDB *ssdb, const Bytes &key){
	std::string val;
	int ret = ssdb->get(key, &val);
	if(ret == -1){
		return -1;
	}
	if(ret == 1){
		return RT_KV;
	}
	if(ssdb->hsize(key) > 0){
		return RT_HASH;
	}
	if(ssdb->zsize(key) > 0){
		return RT_ZSET;
	}
	if(ssdb->qsize(key) > 0){
		return RT_QUEUE;
	}
	return RT_NONE;
}

static int64_t clear_zset(SSDB *ssdb, const Bytes &name){
	int64_t count = 0;
	std::string key_start, score_start;
	while(1){
		ZIterator *it = ssdb->zscan(name, key_start, score_start, "", 1000);
		int num = 0;
		while(it->next()){
			key_start = it->key;
			score_start = it->score;
			if(ssdb->zdel(name, key_start) == -1){
				delete it;
				return -1;
			}
			num ++;
		}
		delete it;
		if(num == 0){
			break;
		}
		count += num;
	}
	return count;
}

static int64_t clear_queue(SSDB *ssdb, const Bytes &name){
	int64_t count = 0;
	std::string item;
	while(1){
		int ret = ssdb->qpop_front(name, &item);
		if(ret == 0){
			break;
		}
		if(ret == -1){
			return -1;
		}
		count ++;
	}
	return count;
}

/*
 * Removes the key from every namespace, the key of redis has one type but it
 * may be stored as a hash, a zset or a list in ssdb.
 * @return 0: not found, 1: removed, -1: error
 */
static int del_key_all(SSDB *ssdb, const Bytes &key){
	int deleted = 0;
	std::string val;
	int ret = ssdb->get(key, &val);
	if(ret == -1){
		return -1;
	}
	if(ret == 1){
		if(ssdb->del(key) == -1){
			return -1;
		}
		deleted = 1;
	}
	if(ssdb->hsize(key) > 0){
		if(ssdb->hclear(key) == -1){
			return -1;
		}
		deleted = 1;
	}
	if(ssdb->zsize(key) > 0){
		if(clear_zset(ssdb, key) == -1){
			return -1;
		}
		deleted = 1;
	}
	if(ssdb->qsize(key) > 0){
		if(clear_queue(ssdb, key) == -1){
			return -1;
		}
		deleted = 1;
	}
	return deleted;
}

/*
 * The pattern of KEYS and SCAN: '*', '?', '[...]' and '\x' as in redis.
 */
static bool glob_match(const char *pattern, int pattern_len, const char *string, int string_len){
	while(pattern_len){
		switch(pattern[0]){
			case '*':
				while(pattern_len >= 2 && pattern[1] == '*'){
					pattern ++;
					pattern_len --;
				}
				if(pattern_len == 1){
					return true;
				}
				while(string_len){
					if(glob_match(pattern + 1, pattern_len - 1, string, string_len)){
						return true;
					}
					string ++;
					string_len --;
				}
				return glob_match(pattern + 1, pattern_len - 1, string, string_len);
			case '?':
				if(string_len == 0){
					return false;
				}
				string ++;
				string_len --;
				break;
			case '[':{
				int i = 1;
				bool match = false;
				bool not_match = false;
				if(pattern_len > i && pattern[i] == '^'){
					not_match = true;
					i ++;
				}
				while(i < pattern_len && pattern[i] != ']'){
					if(pattern[i] == '\\' && i + 1 < pattern_len){
						i ++;
						if(string_len && pattern[i] == string[0]){
							match = true;
						}
						i ++;
					}else if(i + 2 < pattern_len && pattern[i+1] == '-' && pattern[i+2] != ']'){
						int start = (unsigned char)pattern[i];
						int end = (unsigned char)pattern[i+2];
						if(start > end){
							int tmp = start;
							start = end;
							end = tmp;
						}
						if(string_len){
							unsigned char c = (unsigned char)string[0];
							if(c >= start && c <= end){
								match = true;
							}
						}
						i += 3;
					}else{
						if(string_len && pattern[i] == string[0]){
							match = true;
						}
						i ++;
					}
				}
				if(not_match){
					match = !match;
				}
				if(!match || string_len == 0){
					return false;
				}
				string ++;
				string_len --;
				if(i < pattern_len){
					i ++; // skip ']'
				}
				pattern += i;
				pattern_len -= i;
				continue;
			}
			case '\\':
				if(pattern_len >= 2){
					pattern ++;
					pattern_len --;
				}
				/* fall through */
			default:
				if(string_len == 0 || pattern[0] != string[0]){
					return false;
				}
				string ++;
				string_len --;
				break;
		}
		pattern ++;
		pattern_len --;
		if(string_len == 0){
			while(pattern_len && pattern[0] == '*'){
				pattern ++;
				pattern_len --;
			}
			break;
		}
	}
	return pattern_len == 0 && string_len == 0;
}

static bool glob_match(const std::string &pattern, const std::string &string){
	return glob_match(pattern.data(), (int)pattern.size(), string.data(), string.size());
}

/*
 * A score of ssdb is an int64, while a Redis score is a double. A score that
 * is an integer is accepted (also as "1.0"), a fractional one is rejected
 * instead of being truncated silently.
 */
static bool score_to_int(const Bytes &score, int64_t *out){
	std::string s = score.String();
	if(s.empty()){
		return false;
	}
	if(str_to_int64_checked(s, out)){
		return true;
	}
	char *end = NULL;
	double d = strtod(s.c_str(), &end);
	if(end == s.c_str() || (end != NULL && *end != '\0')){
		return false;
	}
	if(d != d || d > 9223372036854775807.0 || d < -9223372036854775808.0){
		return false;
	}
	if((double)(int64_t)d != d){
		return false;
	}
	*out = (int64_t)d;
	return true;
}

/* parses a double, the whole string has to be a number */
static bool parse_double(const Bytes &bytes, double *out){
	std::string s = bytes.String();
	if(s.empty()){
		return false;
	}
	char *end = NULL;
	double d = strtod(s.c_str(), &end);
	if(end == s.c_str() || (end != NULL && *end != '\0')){
		return false;
	}
	*out = d;
	return true;
}

/* formats a double the way INCRBYFLOAT does */
static std::string format_double(double d){
	char buf[64];
	snprintf(buf, sizeof(buf), "%.17g", d);
	return std::string(buf);
}

static void resp_bulk(std::string *out, const std::string &s){
	out->append("$");
	out->append(str((int)s.size()));
	out->append("\r\n");
	out->append(s);
	out->append("\r\n");
}

/* appends the reply of a scan: [cursor, [element, ...]] */
static void resp_scan(std::string *out, uint64_t cursor, const std::vector<std::string> &items){
	out->append("*2\r\n");
	resp_bulk(out, str((uint64_t)cursor));
	out->append("*");
	out->append(str((int)items.size()));
	out->append("\r\n");
	for(size_t i=0; i<items.size(); i++){
		resp_bulk(out, items[i]);
	}
}

/* ---------------------------------------------------------------- kv */

int proc_redis_set(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	CHECK_KV_KEY_RANGE(1);

	bool nx = false;
	bool xx = false;
	bool keep_ttl = false;
	bool has_expire = false;
	int64_t expire_at = 0;
	for(int i=3; i<(int)req.size(); i++){
		std::string opt = req[i].String();
		strtolower(&opt);
		if(opt == "nx"){
			nx = true;
		}else if(opt == "xx"){
			xx = true;
		}else if(opt == "keepttl"){
			keep_ttl = true;
		}else if(opt == "ex" || opt == "px" || opt == "exat" || opt == "pxat"){
			if(i + 1 >= (int)req.size()){
				reply_error(resp, "syntax error");
				return 0;
			}
			int64_t v = 0;
			if(!str_to_int64_checked(req[i+1].String(), &v) || v <= 0 || v > REDIS_STRING_MAX){
				reply_error(resp, "invalid expire time in 'set' command");
				return 0;
			}
			if(opt == "ex"){
				expire_at = time_ms() + v * 1000;
			}else if(opt == "px"){
				expire_at = time_ms() + v;
			}else if(opt == "exat"){
				expire_at = v * 1000;
			}else{
				expire_at = v;
			}
			has_expire = true;
			i ++;
		}else{
			reply_error(resp, "syntax error");
			return 0;
		}
	}
	if(nx && xx){
		reply_error(resp, "syntax error");
		return 0;
	}

	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	bool exists = (type != RT_NONE);
	if((nx && exists) || (xx && !exists)){
		resp->push_back("not_found");
		return 0;
	}

	Locking l(&serv->expiration->mutex);
	if(exists && type != RT_KV){
		// SET replaces a key of every type
		if(del_key_all(serv->ssdb, req[1]) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	if(serv->ssdb->set(req[1], req[2]) == -1){
		resp->push_back("error");
		return 0;
	}

	if(has_expire){
		int64_t ttl_ms = expire_at - time_ms();
		if(ttl_ms <= 0){
			serv->ssdb->del(req[1]);
			serv->expiration->del_ttl(req[1]);
		}else if(serv->expiration->set_ttl_ms(req[1], ttl_ms) == -1){
			resp->push_back("error");
			return 0;
		}
	}else if(!keep_ttl){
		// a plain SET removes the expire, as in redis
		serv->expiration->del_ttl(req[1]);
	}
	resp->push_back("ok");
	return 0;
}

int proc_redis_setnx(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	CHECK_KV_KEY_RANGE(1);

	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	if(type != RT_NONE){
		resp->reply_int(0, 0);
		return 0;
	}
	int ret = serv->ssdb->set(req[1], req[2]);
	if(ret == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, 1);
	return 0;
}

int proc_redis_append(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	CHECK_KV_KEY_RANGE(1);

	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	if(type != RT_NONE && type != RT_KV){
		reply_error(resp, "WRONGTYPE Operation against a key holding the wrong kind of value");
		return 0;
	}
	std::string val;
	if(type == RT_KV){
		if(serv->ssdb->get(req[1], &val) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	if((int64_t)val.size() + req[2].size() > REDIS_STRING_MAX){
		reply_error(resp, "string exceeds maximum allowed size (512MB)");
		return 0;
	}
	val.append(req[2].data(), req[2].size());
	if(serv->ssdb->set(req[1], val) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, (int64_t)val.size());
	return 0;
}

int proc_redis_setrange(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(4);
	CHECK_KV_KEY_RANGE(1);

	int64_t offset = 0;
	if(!str_to_int64_checked(req[2].String(), &offset) || offset < 0){
		reply_error(resp, "offset is out of range");
		return 0;
	}
	if(offset > REDIS_STRING_MAX || offset + req[3].size() > REDIS_STRING_MAX){
		reply_error(resp, "string exceeds maximum allowed size (512MB)");
		return 0;
	}
	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	if(type != RT_NONE && type != RT_KV){
		reply_error(resp, "WRONGTYPE Operation against a key holding the wrong kind of value");
		return 0;
	}
	std::string val;
	if(type == RT_KV){
		if(serv->ssdb->get(req[1], &val) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	if(req[3].size() == 0){
		resp->reply_int(0, (int64_t)val.size());
		return 0;
	}
	if((int64_t)val.size() < offset + req[3].size()){
		val.resize(offset + req[3].size(), '\0');
	}
	memcpy(&val[offset], req[3].data(), req[3].size());
	if(serv->ssdb->set(req[1], val) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, (int64_t)val.size());
	return 0;
}

int proc_redis_incrbyfloat(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	CHECK_KV_KEY_RANGE(1);

	double by = 0;
	if(!parse_double(req[2], &by)){
		reply_error(resp, "value is not a valid float");
		return 0;
	}
	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	if(type != RT_NONE && type != RT_KV){
		reply_error(resp, "WRONGTYPE Operation against a key holding the wrong kind of value");
		return 0;
	}
	double cur = 0;
	if(type == RT_KV){
		std::string val;
		if(serv->ssdb->get(req[1], &val) == -1){
			resp->push_back("error");
			return 0;
		}
		if(!parse_double(Bytes(val), &cur)){
			reply_error(resp, "value is not a valid float");
			return 0;
		}
	}
	double new_val = cur + by;
	if(new_val != new_val || new_val > 1e308 || new_val < -1e308){
		reply_error(resp, "increment would produce NaN or Infinity");
		return 0;
	}
	std::string s = format_double(new_val);
	if(serv->ssdb->set(req[1], s) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->push_back("ok");
	resp->push_back(s);
	return 0;
}

int proc_redis_exists(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	int64_t count = 0;
	for(int i=1; i<(int)req.size(); i++){
		int type = key_type(serv->ssdb, req[i]);
		if(type == -1){
			resp->push_back("error");
			return 0;
		}
		if(type != RT_NONE){
			count ++;
		}
	}
	resp->reply_int(0, count);
	return 0;
}

int proc_redis_del(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	Locking l(&serv->expiration->mutex);
	int64_t count = 0;
	for(int i=1; i<(int)req.size(); i++){
		int ret = del_key_all(serv->ssdb, req[i]);
		if(ret == -1){
			resp->push_back("error");
			return 0;
		}
		if(ret > 0){
			serv->expiration->del_ttl(req[i]);
			count ++;
		}
	}
	resp->reply_int(0, count);
	return 0;
}

int proc_redis_type(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	int type = key_type(serv->ssdb, req[1]);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	resp->push_back("ok");
	resp->push_back(type_name(type));
	return 0;
}

/*
 * @param when the expire time, relative in milliseconds when absolute is
 *        false, otherwise an absolute time in milliseconds
 */
static int do_expire(SSDBServer *serv, const Bytes &key, int64_t when, bool absolute, Response *resp){
	int type = key_type(serv->ssdb, key);
	if(type == -1){
		resp->push_back("error");
		return 0;
	}
	if(type == RT_NONE){
		resp->reply_int(0, 0);
		return 0;
	}

	Locking l(&serv->expiration->mutex);
	int64_t ttl_ms = absolute? (when - time_ms()) : when;
	if(ttl_ms <= 0){
		// the key expires right away
		if(del_key_all(serv->ssdb, key) == -1){
			resp->push_back("error");
			return 0;
		}
		serv->expiration->del_ttl(key);
		resp->reply_int(0, 1);
		return 0;
	}
	if(serv->expiration->set_ttl_ms(key, ttl_ms) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, 1);
	return 0;
}

static int expire_seconds(SSDBServer *serv, const Request &req, Response *resp, bool absolute){
	int64_t seconds = 0;
	if(!str_to_int64_checked(req[2].String(), &seconds)){
		reply_error(resp, "value is not an integer or out of range");
		return 0;
	}
	if(seconds > INT64_MAX / 1000){
		reply_error(resp, "invalid expire time");
		return 0;
	}
	return do_expire(serv, req[1], seconds * 1000, absolute, resp);
}

int proc_redis_expire(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	return expire_seconds(serv, req, resp, false);
}

int proc_redis_expireat(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);
	return expire_seconds(serv, req, resp, true);
}

int proc_redis_pexpire(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);

	int64_t ms = 0;
	if(!str_to_int64_checked(req[2].String(), &ms)){
		reply_error(resp, "value is not an integer or out of range");
		return 0;
	}
	return do_expire(serv, req[1], ms, false, resp);
}

int proc_redis_pexpireat(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);

	int64_t ms = 0;
	if(!str_to_int64_checked(req[2].String(), &ms)){
		reply_error(resp, "value is not an integer or out of range");
		return 0;
	}
	return do_expire(serv, req[1], ms, true, resp);
}

int proc_redis_persist(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	if(key_type(serv->ssdb, req[1]) == RT_NONE){
		resp->reply_int(0, 0);
		return 0;
	}
	Locking l(&serv->expiration->mutex);
	int64_t ex = 0;
	if(!serv->expiration->get_expire_at(req[1], &ex)){
		resp->reply_int(0, 0);
		return 0;
	}
	serv->expiration->del_ttl(req[1]);
	resp->reply_int(0, 1);
	return 0;
}

static void reply_ttl(SSDBServer *serv, const Bytes &key, Response *resp, bool in_ms){
	int type = key_type(serv->ssdb, key);
	if(type == -1){
		resp->push_back("error");
		return;
	}
	if(type == RT_NONE){
		// -2: the key does not exist
		resp->reply_int(0, -2);
		return;
	}
	int64_t ex = 0;
	if(!serv->expiration->get_expire_at(key, &ex)){
		// -1: the key has no expire
		resp->reply_int(0, -1);
		return;
	}
	int64_t left = ex - time_ms();
	if(left < 0){
		left = 0;
	}
	resp->reply_int(0, in_ms? left : left / 1000);
}

int proc_redis_ttl(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);
	reply_ttl(serv, req[1], resp, false);
	return 0;
}

int proc_redis_pttl(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);
	reply_ttl(serv, req[1], resp, true);
	return 0;
}

int proc_redis_keys(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	std::string pattern = req[1].String();
	KIterator *it = serv->ssdb->scan("", "", UINT64_MAX);
	it->return_val(false);
	resp->push_back("ok");
	while(it->next()){
		if(glob_match(pattern, it->key)){
			resp->push_back(it->key);
		}
	}
	delete it;
	return 0;
}

/*
 * SCAN cursor [MATCH pattern] [COUNT count]
 *
 * The cursor is the number of keys that were passed, the keys of ssdb are
 * read in order, so the next call continues after them. An element may be
 * returned twice when the data changed between two calls, as in redis.
 */
int proc_redis_scan(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	uint64_t cursor = 0;
	if(!str_to_uint64_checked(req[1].String(), &cursor)){
		reply_error(resp, "invalid cursor");
		return 0;
	}
	if(cursor > ((uint64_t)1 << 60)){
		reply_error(resp, "invalid cursor");
		return 0;
	}
	int64_t count = 10;
	std::string pattern;
	for(int i=2; i<(int)req.size(); i++){
		std::string opt = req[i].String();
		strtolower(&opt);
		if(opt == "match" && i + 1 < (int)req.size()){
			pattern = req[i+1].String();
			i ++;
		}else if(opt == "count" && i + 1 < (int)req.size()){
			count = req[i+1].Int64();
			if(count <= 0){
				count = 10;
			}
			i ++;
		}else{
			reply_error(resp, "syntax error");
			return 0;
		}
	}

	uint64_t idx = 0;
	bool more = false;
	std::vector<std::string> keys;
	KIterator *it = serv->ssdb->scan("", "", cursor + count + 1);
	it->return_val(false);
	while(it->next()){
		idx ++;
		if(idx <= cursor){
			continue;
		}
		if(idx > cursor + (uint64_t)count){
			more = true;
			break;
		}
		if(pattern.empty() || glob_match(pattern, it->key)){
			keys.push_back(it->key);
		}
	}
	delete it;

	uint64_t next_cursor = more? (cursor + count) : 0;
	std::string out;
	resp_scan(&out, next_cursor, keys);
	resp->push_back("raw");
	resp->push_back(out);
	return 0;
}

/* -------------------------------------------------------------- hash */

int proc_redis_hset(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	if(req.size() < 4 || (req.size() - 2) % 2 != 0){
		reply_error(resp, "wrong number of arguments for 'hset'");
		return 0;
	}
	int64_t added = 0;
	for(int i=2; i+1<(int)req.size(); i+=2){
		std::string old;
		int ret = serv->ssdb->hget(req[1], req[i], &old);
		if(ret == -1){
			resp->push_back("error");
			return 0;
		}
		if(ret == 0){
			added ++;
		}
		if(serv->ssdb->hset(req[1], req[i], req[i+1]) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	resp->reply_int(0, added);
	return 0;
}

int proc_redis_hsetnx(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(4);

	std::string old;
	int ret = serv->ssdb->hget(req[1], req[2], &old);
	if(ret == -1){
		resp->push_back("error");
		return 0;
	}
	if(ret == 1){
		resp->reply_int(0, 0);
		return 0;
	}
	if(serv->ssdb->hset(req[1], req[2], req[3]) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, 1);
	return 0;
}

int proc_redis_hscan(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);

	uint64_t cursor = 0;
	if(!str_to_uint64_checked(req[2].String(), &cursor) || cursor > ((uint64_t)1 << 60)){
		reply_error(resp, "invalid cursor");
		return 0;
	}
	int64_t count = 10;
	std::string pattern;
	for(int i=3; i<(int)req.size(); i++){
		std::string opt = req[i].String();
		strtolower(&opt);
		if(opt == "match" && i + 1 < (int)req.size()){
			pattern = req[i+1].String();
			i ++;
		}else if(opt == "count" && i + 1 < (int)req.size()){
			count = req[i+1].Int64();
			if(count <= 0){
				count = 10;
			}
			i ++;
		}else{
			reply_error(resp, "syntax error");
			return 0;
		}
	}

	uint64_t idx = 0;
	bool more = false;
	std::vector<std::string> items;
	HIterator *it = serv->ssdb->hscan(req[1], "", "", cursor + count + 1);
	while(it->next()){
		idx ++;
		if(idx <= cursor){
			continue;
		}
		if(idx > cursor + (uint64_t)count){
			more = true;
			break;
		}
		if(pattern.empty() || glob_match(pattern, it->key)){
			items.push_back(it->key);
			items.push_back(it->val);
		}
	}
	delete it;

	std::string out;
	resp_scan(&out, more? (cursor + count) : 0, items);
	resp->push_back("raw");
	resp->push_back(out);
	return 0;
}

/* -------------------------------------------------------------- zset */

int proc_redis_zadd(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	if(req.size() < 4 || (req.size() - 2) % 2 != 0){
		reply_error(resp, "wrong number of arguments for 'zadd'");
		return 0;
	}
	const Bytes &name = req[1];
	int64_t added = 0;
	for(int i=2; i+1<(int)req.size(); i+=2){
		int64_t score = 0;
		if(!score_to_int(req[i+1], &score)){
			reply_error(resp, "score is not an integer, the scores of a ssdb zset are int64");
			return 0;
		}
		std::string old;
		int ret = serv->ssdb->zget(name, req[i], &old);
		if(ret == -1){
			resp->push_back("error");
			return 0;
		}
		if(ret == 0){
			added ++;
		}
		if(serv->ssdb->zset(name, req[i], str(score)) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	resp->reply_int(0, added);
	return 0;
}

int proc_redis_zincr(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(4);

	int64_t by = 0;
	if(!score_to_int(req[3], &by)){
		reply_error(resp, "increment is not an integer, the scores of a ssdb zset are int64");
		return 0;
	}
	int64_t new_val = 0;
	int ret = serv->ssdb->zincr(req[1], req[2], by, &new_val);
	if(ret == -1){
		resp->push_back("error");
		return 0;
	}
	if(ret == 0){
		reply_error(resp, "value is not an integer or out of range");
		return 0;
	}
	resp->push_back("ok");
	resp->push_back(str(new_val));
	return 0;
}

int proc_redis_zscan(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(3);

	uint64_t cursor = 0;
	if(!str_to_uint64_checked(req[2].String(), &cursor) || cursor > ((uint64_t)1 << 60)){
		reply_error(resp, "invalid cursor");
		return 0;
	}
	int64_t count = 10;
	std::string pattern;
	for(int i=3; i<(int)req.size(); i++){
		std::string opt = req[i].String();
		strtolower(&opt);
		if(opt == "match" && i + 1 < (int)req.size()){
			pattern = req[i+1].String();
			i ++;
		}else if(opt == "count" && i + 1 < (int)req.size()){
			count = req[i+1].Int64();
			if(count <= 0){
				count = 10;
			}
			i ++;
		}else{
			reply_error(resp, "syntax error");
			return 0;
		}
	}

	uint64_t idx = 0;
	bool more = false;
	std::vector<std::string> items;
	ZIterator *it = serv->ssdb->zscan(req[1], "", "", "", cursor + count + 1);
	while(it->next()){
		idx ++;
		if(idx <= cursor){
			continue;
		}
		if(idx > cursor + (uint64_t)count){
			more = true;
			break;
		}
		if(pattern.empty() || glob_match(pattern, it->key)){
			items.push_back(it->key);
			items.push_back(it->score);
		}
	}
	delete it;

	std::string out;
	resp_scan(&out, more? (cursor + count) : 0, items);
	resp->push_back("raw");
	resp->push_back(out);
	return 0;
}

static void zpop_do(SSDBServer *serv, const Bytes &name, const Request &req, Response *resp, bool from_min){
	int64_t count = 1;
	if(req.size() > 2){
		count = req[2].Int64();
	}
	if(count < 0){
		reply_error(resp, "value is out of range, must be positive");
		return;
	}

	/*
	 * The items are collected with one iterator and removed afterwards: a
	 * write that is not flushed yet is not visible to an iterator, so a
	 * second zrange in the same command would still return the same item.
	 */
	std::vector<std::string> found;
	if(count > 0){
		ZIterator *it = from_min?
			serv->ssdb->zrange(name, 0, count) :
			serv->ssdb->zrrange(name, 0, count);
		while(it->next()){
			found.push_back(it->key);
			found.push_back(it->score);
		}
		delete it;
	}
	std::vector<std::string> items;
	for(size_t i=0; i+1<found.size(); i+=2){
		if(serv->ssdb->zdel(name, found[i]) == -1){
			resp->push_back("error");
			return;
		}
		items.push_back(found[i]);
		items.push_back(found[i+1]);
	}
	if(items.empty()){
		// an empty array, as redis returns for a missing key
		resp->push_back("ok");
		return;
	}
	resp->push_back("ok");
	for(size_t i=0; i<items.size(); i++){
		resp->push_back(items[i]);
	}
}

int proc_redis_zpopmin(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);
	zpop_do(serv, req[1], req, resp, true);
	return 0;
}

int proc_redis_zpopmax(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);
	zpop_do(serv, req[1], req, resp, false);
	return 0;
}

int proc_redis_zrandmember(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(2);

	int64_t size = serv->ssdb->zsize(req[1]);
	if(size == -1){
		resp->push_back("error");
		return 0;
	}
	if(size == 0){
		resp->push_back("not_found");
		return 0;
	}

	if(req.size() < 3){
		// a single member
		int64_t offset = rand() % size;
		ZIterator *it = serv->ssdb->zrange(req[1], offset, 1);
		std::string member;
		bool found = it->next();
		if(found){
			member = it->key;
		}
		delete it;
		if(!found){
			resp->push_back("not_found");
			return 0;
		}
		resp->push_back("ok");
		resp->push_back(member);
		return 0;
	}

	int64_t count = req[2].Int64();
	std::vector<std::string> items;
	if(count != 0){
		// a negative count allows the same member to be returned twice
		int64_t n = count < 0? -count : count;
		if(count > size){
			count = size;
			n = size;
		}
		std::vector<std::string> all;
		if(count > 0){
			ZIterator *it = serv->ssdb->zrange(req[1], 0, count);
			while(it->next()){
				all.push_back(it->key);
			}
			delete it;
			items = all;
		}else{
			for(int64_t i=0; i<n; i++){
				int64_t offset = rand() % size;
				ZIterator *it = serv->ssdb->zrange(req[1], offset, 1);
				if(it->next()){
					items.push_back(it->key);
				}
				delete it;
			}
		}
	}
	std::string out;
	out.append("*");
	out.append(str((int)items.size()));
	out.append("\r\n");
	for(size_t i=0; i<items.size(); i++){
		resp_bulk(&out, items[i]);
	}
	resp->push_back("raw");
	resp->push_back(out);
	return 0;
}

/* -------------------------------------------------------------- list */

static int rebuild_list(SSDB *ssdb, const Bytes &name, const std::vector<std::string> &items){
	if(clear_queue(ssdb, name) == -1){
		return -1;
	}
	for(size_t i=0; i<items.size(); i++){
		if(ssdb->qpush_back(name, Bytes(items[i])) == -1){
			return -1;
		}
	}
	return 0;
}

int proc_redis_ltrim(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(4);

	int64_t start = req[2].Int64();
	int64_t stop = req[3].Int64();
	int64_t size = serv->ssdb->qsize(req[1]);
	if(size == -1){
		resp->push_back("error");
		return 0;
	}
	if(size == 0){
		resp->push_back("ok");
		return 0;
	}
	if(start < 0){
		start = size + start;
	}
	if(stop < 0){
		stop = size + stop;
	}
	if(start < 0){
		start = 0;
	}
	if(stop >= size){
		stop = size - 1;
	}
	if(start == 0 && stop == size - 1){
		resp->push_back("ok");
		return 0;
	}
	std::vector<std::string> list;
	if(start > stop || start >= size){
		// the whole list is removed
		list.clear();
	}else{
		if(serv->ssdb->qslice(req[1], start, stop, &list) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	if(rebuild_list(serv->ssdb, req[1], list) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->push_back("ok");
	return 0;
}

int proc_redis_lrem(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(4);

	int64_t count = req[2].Int64();
	int64_t size = serv->ssdb->qsize(req[1]);
	if(size == -1){
		resp->push_back("error");
		return 0;
	}
	if(size == 0){
		resp->reply_int(0, 0);
		return 0;
	}
	std::vector<std::string> list;
	if(serv->ssdb->qslice(req[1], 0, -1, &list) == -1){
		resp->push_back("error");
		return 0;
	}

	std::vector<std::string> out;
	int64_t removed = 0;
	if(count >= 0){
		for(size_t i=0; i<list.size(); i++){
			if(list[i] == req[3].String() && (count == 0 || removed < count)){
				removed ++;
				continue;
			}
			out.push_back(list[i]);
		}
	}else{
		int64_t limit = -count;
		std::vector<bool> drop(list.size(), false);
		for(int i=(int)list.size()-1; i>=0 && removed < limit; i--){
			if(list[i] == req[3].String()){
				drop[i] = true;
				removed ++;
			}
		}
		for(size_t i=0; i<list.size(); i++){
			if(!drop[i]){
				out.push_back(list[i]);
			}
		}
	}
	if(removed > 0){
		if(rebuild_list(serv->ssdb, req[1], out) == -1){
			resp->push_back("error");
			return 0;
		}
	}
	resp->reply_int(0, removed);
	return 0;
}

int proc_redis_linsert(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	CHECK_NUM_PARAMS(5);

	std::string where = req[2].String();
	strtolower(&where);
	bool before;
	if(where == "before"){
		before = true;
	}else if(where == "after"){
		before = false;
	}else{
		reply_error(resp, "syntax error");
		return 0;
	}

	int64_t size = serv->ssdb->qsize(req[1]);
	if(size == -1){
		resp->push_back("error");
		return 0;
	}
	if(size == 0){
		// the key does not exist
		resp->reply_int(0, 0);
		return 0;
	}
	std::vector<std::string> list;
	if(serv->ssdb->qslice(req[1], 0, -1, &list) == -1){
		resp->push_back("error");
		return 0;
	}
	std::vector<std::string> out;
	std::string pivot = req[3].String();
	bool found = false;
	for(size_t i=0; i<list.size(); i++){
		if(!found && list[i] == pivot){
			found = true;
			if(before){
				out.push_back(req[4].String());
				out.push_back(list[i]);
			}else{
				out.push_back(list[i]);
				out.push_back(req[4].String());
			}
			continue;
		}
		out.push_back(list[i]);
	}
	if(!found){
		resp->reply_int(0, -1);
		return 0;
	}
	if(rebuild_list(serv->ssdb, req[1], out) == -1){
		resp->push_back("error");
		return 0;
	}
	resp->reply_int(0, (int64_t)out.size());
	return 0;
}

/*
 * The blocking pop of redis. ssdb has no way to wait for a push, the command
 * therefore waits in this thread and looks at the list every 10 ms. The
 * number of waits at the same time is limited: a command occupies a worker
 * thread, and all of them are needed to serve the other connections.
 */
static const int MAX_BLOCKING_WAITS = 4;
static Mutex blocking_mutex;
static int blocking_waits = 0;

static int blpop_do(NetworkServer *net, const Request &req, Response *resp, bool front){
	SSDBServer *serv = (SSDBServer *)net->data;
	if(req.size() < 3){
		reply_error(resp, "wrong number of arguments for 'blpop'");
		return 0;
	}
	double timeout = 0;
	if(!parse_double(req[req.size()-1], &timeout) || timeout < 0){
		reply_error(resp, "timeout is not a float or out of range");
		return 0;
	}
	int64_t deadline = 0;
	if(timeout > 0){
		if(timeout > 1e9){
			timeout = 1e9;
		}
		deadline = time_ms() + (int64_t)(timeout * 1000);
	}

	bool counted = false;
	for(;;){
		for(int i=1; i<(int)req.size()-1; i++){
			std::string item;
			int ret = front?
				serv->ssdb->qpop_front(req[i], &item) :
				serv->ssdb->qpop_back(req[i], &item);
			if(ret == -1){
				if(counted){
					Locking l(&blocking_mutex);
					blocking_waits --;
				}
				resp->push_back("error");
				return 0;
			}
			if(ret == 1){
				if(counted){
					Locking l(&blocking_mutex);
					blocking_waits --;
				}
				resp->push_back("ok");
				resp->push_back(req[i].String());
				resp->push_back(item);
				return 0;
			}
		}

		// nothing to pop
		bool can_wait = false;
		{
			Locking l(&blocking_mutex);
			if(!counted){
				if(blocking_waits < MAX_BLOCKING_WAITS){
					blocking_waits ++;
					counted = true;
					can_wait = true;
				}
			}else{
				can_wait = true;
			}
		}
		if(!can_wait){
			// too many commands are waiting already, do not block a thread
			resp->push_back("not_found");
			return 0;
		}
		if(quit){
			Locking l(&blocking_mutex);
			blocking_waits --;
			resp->push_back("not_found");
			return 0;
		}
		if(timeout > 0 && time_ms() >= deadline){
			Locking l(&blocking_mutex);
			blocking_waits --;
			resp->push_back("not_found");
			return 0;
		}
		usleep(10 * 1000);
	}
}

int proc_redis_blpop(NetworkServer *net, Link *link, const Request &req, Response *resp){
	return blpop_do(net, req, resp, true);
}

int proc_redis_brpop(NetworkServer *net, Link *link, const Request &req, Response *resp){
	return blpop_do(net, req, resp, false);
}

/* ----------------------------------------------------- multi and exec */

int proc_redis_multi(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("ok");
	return 0;
}

int proc_redis_discard(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("ok");
	return 0;
}

int proc_redis_unwatch(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("ok");
	return 0;
}

int proc_redis_watch(NetworkServer *net, Link *link, const Request &req, Response *resp){
	/*
	 * WATCH needs the keys to remember who reads them, which ssdb does not
	 * have. It is rejected so that a client does not believe it is protected
	 * against a concurrent change.
	 */
	reply_error(resp, "WATCH is not supported by ssdb");
	return 0;
}

int proc_redis_exec(NetworkServer *net, Link *link, const Request &req, Response *resp){
	RedisLink *rl = link->redis_link();
	std::vector<RedisReplyCtx> queue;
	if(rl == NULL || !rl->take_exec_queue(&queue)){
		reply_error(resp, "EXEC without MULTI");
		return 0;
	}

	/*
	 * The commands run one after the other in this thread. This command is
	 * handled by the writer pool, which runs one command at a time, so no
	 * other write can interleave with the block.
	 */
	std::string out;
	out.append("*");
	out.append(str((int)queue.size()));
	out.append("\r\n");
	for(size_t i=0; i<queue.size(); i++){
		RedisReplyCtx &ctx = queue[i];
		std::vector<Bytes> sub_req;
		for(size_t j=0; j<ctx.args.size(); j++){
			sub_req.push_back(Bytes(ctx.args[j].data(), (int)ctx.args[j].size()));
		}
		if(sub_req.empty()){
			out.append("-ERR empty command\r\n");
			continue;
		}
		Command *cmd = net->proc_map.get_proc(sub_req[0]);
		if(cmd == NULL || cmd->proc == NULL){
			out.append("-ERR unknown command '");
			out.append(sub_req[0].String());
			out.append("'\r\n");
			continue;
		}
		Response sub;
		cmd->proc(net, link, sub_req, &sub);
		out.append(redis_format_resp(ctx.desc, ctx.args, sub.resp));
	}
	resp->push_back("raw");
	resp->push_back(out);
	return 0;
}

int proc_redis_queued(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("ok");
	resp->push_back("QUEUED");
	return 0;
}

int proc_redis_syntax_error(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("client_error");
	if(req.size() >= 2 && req[1].size() > 0){
		resp->push_back(req[1].String());
	}else{
		resp->push_back("syntax error");
	}
	return 0;
}

int proc_redis_unknown_command(NetworkServer *net, Link *link, const Request &req, Response *resp){
	std::string msg = "unknown command '";
	if(req.size() >= 2){
		msg.append(req[1].String());
	}
	msg.append("'");
	resp->push_back("client_error");
	resp->push_back(msg);
	return 0;
}

/* ------------------------------------------------------------- system */

int proc_redis_echo(NetworkServer *net, Link *link, const Request &req, Response *resp){
	CHECK_NUM_PARAMS(2);
	resp->push_back("ok");
	resp->push_back(req[1].String());
	return 0;
}

int proc_redis_select(NetworkServer *net, Link *link, const Request &req, Response *resp){
	CHECK_NUM_PARAMS(2);
	if(req[1] == "0"){
		resp->push_back("ok");
		return 0;
	}
	// ssdb has a single database
	reply_error(resp, "SELECT is not supported, ssdb has only one database");
	return 0;
}

int proc_redis_quit(NetworkServer *net, Link *link, const Request &req, Response *resp){
	resp->push_back("ok");
	return 0;
}

int proc_redis_client(NetworkServer *net, Link *link, const Request &req, Response *resp){
	std::string sub;
	if(req.size() >= 2){
		sub = req[1].String();
		strtolower(&sub);
	}
	std::string out;
	if(sub == "getname"){
		// the name is not stored
		resp->push_back("raw");
		resp->push_back("$0\r\n\r\n");
		return 0;
	}
	if(sub == "id"){
		resp->push_back("raw");
		resp->push_back(":1\r\n");
		return 0;
	}
	if(sub == "setname" || sub == "setinfo" || sub == "no-evict" || sub == "no-touch"){
		// accepted, they have no effect
		resp->push_back("ok");
		return 0;
	}
	reply_error(resp, "CLIENT subcommand is not supported by ssdb");
	return 0;
}

int proc_redis_command(NetworkServer *net, Link *link, const Request &req, Response *resp){
	// the commands are not described, an empty list is returned
	resp->push_back("ok");
	return 0;
}

int proc_redis_info(NetworkServer *net, Link *link, const Request &req, Response *resp){
	SSDBServer *serv = (SSDBServer *)net->data;
	std::string out;
	out.append("# Server\r\n");
	out.append("ssdb_version:");
	out.append(SSDB_VERSION);
	out.append("\r\n");
	out.append("# Keyspace\r\n");
	out.append("dbsize:");
	out.append(str(serv->ssdb->size()));
	out.append("\r\n");
	resp->push_back("ok");
	resp->push_back(out);
	return 0;
}
