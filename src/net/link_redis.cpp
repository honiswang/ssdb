/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#include "link_redis.h"
#include <map>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum REPLY{
	REPLY_BULK = 0,
	REPLY_MULTI_BULK,
	REPLY_INT,
	REPLY_STATUS,
	// a simple status that is not "OK", the value is the first response item
	REPLY_STATUS_VAL
};

enum STRATEGY{
	STRATEGY_AUTO,
	STRATEGY_PING,
	STRATEGY_MGET,
	STRATEGY_HMGET,
	STRATEGY_HGETALL,
	STRATEGY_HKEYS,
	STRATEGY_HVALS,
	STRATEGY_SETEX,
	STRATEGY_ZRANGE,
	STRATEGY_ZREVRANGE,
	STRATEGY_ZRANGEBYSCORE,
	STRATEGY_ZREVRANGEBYSCORE,
	STRATEGY_ZADD,
	STRATEGY_ZINCRBY,
	STRATEGY_REMRANGEBYRANK,
	STRATEGY_REMRANGEBYSCORE,
	STRATEGY_NULL
};

// upper bound for the number of arguments in a single redis request
static const int MAX_REDIS_ARGS = 1024 * 1024;

static bool inited = false;
static std::map<std::string, RedisRequestDesc> cmd_table;

struct RedisCommand_raw
{
	int strategy;
	const char *redis_cmd;
	const char *ssdb_cmd;
	int reply_type;
};

static RedisCommand_raw cmds_raw[] = {
	{STRATEGY_AUTO, "auth",		"auth",			REPLY_STATUS},
	{STRATEGY_PING, "ping",		"ping",			REPLY_STATUS},
	{STRATEGY_AUTO, "echo",		"redis_echo",		REPLY_BULK},
	{STRATEGY_AUTO, "quit",		"redis_quit",		REPLY_STATUS},

	{STRATEGY_AUTO, "get",		"get",			REPLY_BULK},
	{STRATEGY_AUTO, "getset",	"getset",		REPLY_BULK},
	{STRATEGY_AUTO, "set",		"redis_set",		REPLY_STATUS},
	{STRATEGY_AUTO, "setnx",	"redis_setnx",		REPLY_INT},
	{STRATEGY_AUTO, "exists",	"redis_exists",		REPLY_INT},
	{STRATEGY_AUTO, "incr",		"incr",			REPLY_INT},
	{STRATEGY_AUTO, "decr",		"decr",			REPLY_INT},
	{STRATEGY_AUTO, "ttl",		"redis_ttl",		REPLY_INT},
	{STRATEGY_AUTO, "pttl",		"redis_pttl",		REPLY_INT},
	{STRATEGY_AUTO, "expire",	"redis_expire",		REPLY_INT},
	{STRATEGY_AUTO, "pexpire",	"redis_pexpire",	REPLY_INT},
	{STRATEGY_AUTO, "expireat",	"redis_expireat",	REPLY_INT},
	{STRATEGY_AUTO, "pexpireat",	"redis_pexpireat",	REPLY_INT},
	{STRATEGY_AUTO, "persist",	"redis_persist",	REPLY_INT},
	{STRATEGY_AUTO, "type",		"redis_type",		REPLY_STATUS_VAL},
	{STRATEGY_AUTO, "getbit",	"getbit",		REPLY_INT},
	{STRATEGY_AUTO, "setbit",	"setbit",		REPLY_INT},
	{STRATEGY_AUTO, "strlen",	"strlen",		REPLY_INT},
	{STRATEGY_AUTO, "bitcount",	"bitcount",		REPLY_INT},
	{STRATEGY_AUTO, "substr",	"getrange",		REPLY_BULK},
	{STRATEGY_AUTO, "getrange",	"getrange",		REPLY_BULK},
	{STRATEGY_AUTO, "append",	"redis_append",		REPLY_INT},
	{STRATEGY_AUTO, "setrange",	"redis_setrange",	REPLY_INT},
	{STRATEGY_AUTO, "incrbyfloat",	"redis_incrbyfloat",	REPLY_BULK},
	{STRATEGY_AUTO, "keys", 	"redis_keys", 		REPLY_MULTI_BULK},
	{STRATEGY_AUTO, "scan", 	"redis_scan", 		REPLY_MULTI_BULK},

	{STRATEGY_AUTO, "hset",		"redis_hset",		REPLY_INT},
	{STRATEGY_AUTO, "hget",		"hget",			REPLY_BULK},
	{STRATEGY_AUTO, "hexists",	"hexists",		REPLY_INT},
	{STRATEGY_AUTO, "hsetnx",	"redis_hsetnx",		REPLY_INT},
	{STRATEGY_AUTO, "hscan",	"redis_hscan",		REPLY_MULTI_BULK},

	{STRATEGY_AUTO, "del",		"redis_del",		REPLY_INT},
	{STRATEGY_AUTO, "unlink",	"redis_del",		REPLY_INT},
	{STRATEGY_AUTO, "mset",		"multi_set",		REPLY_STATUS},
	{STRATEGY_AUTO, "incrby",	"incr",			REPLY_INT},
	{STRATEGY_AUTO, "decrby",	"decr",			REPLY_INT},

	{STRATEGY_AUTO, "hmset",	"multi_hset",		REPLY_STATUS},
	{STRATEGY_AUTO, "hdel",		"multi_hdel",		REPLY_INT},
	{STRATEGY_AUTO, "hmdel",	"multi_hdel",		REPLY_INT},
	{STRATEGY_AUTO, "hlen",		"hsize",		REPLY_INT},
	{STRATEGY_AUTO, "hincrby",	"hincr",		REPLY_INT},

	{STRATEGY_AUTO, "zcard",	"zsize",		REPLY_INT},
	{STRATEGY_AUTO, "zscore",	"zget",			REPLY_BULK},
	{STRATEGY_AUTO, "zrem",		"multi_zdel",		REPLY_INT},
	{STRATEGY_AUTO, "zrank",	"zrank",		REPLY_INT},
	{STRATEGY_AUTO, "zrevrank",	"zrrank",		REPLY_INT},
	{STRATEGY_AUTO, "zcount",	"zcount",		REPLY_INT},
	{STRATEGY_REMRANGEBYRANK, "zremrangebyrank",	"zremrangebyrank",		REPLY_INT},
	{STRATEGY_REMRANGEBYSCORE, "zremrangebyscore",	"zremrangebyscore",		REPLY_INT},
	{STRATEGY_AUTO, "zpopmin",	"redis_zpopmin",	REPLY_MULTI_BULK},
	{STRATEGY_AUTO, "zpopmax",	"redis_zpopmax",	REPLY_MULTI_BULK},
	{STRATEGY_AUTO, "zrandmember",	"redis_zrandmember",	REPLY_BULK},
	{STRATEGY_AUTO, "zscan",	"redis_zscan",		REPLY_MULTI_BULK},

	/////////////////////////////////////
	{STRATEGY_MGET, "mget",		"multi_get",	REPLY_MULTI_BULK},
	{STRATEGY_HMGET, "hmget",	"multi_hget",	REPLY_MULTI_BULK},

	{STRATEGY_HGETALL,	"hgetall",		"hgetall",		REPLY_MULTI_BULK},
	{STRATEGY_HKEYS,	"hkeys", 		"hkeys", 		REPLY_MULTI_BULK},
	{STRATEGY_HVALS,	"hvals", 		"hvals", 		REPLY_MULTI_BULK},
	{STRATEGY_SETEX,	"setex",		"setx", 		REPLY_STATUS},
	{STRATEGY_ZRANGE,	"zrange",		"zrange",		REPLY_MULTI_BULK},
	{STRATEGY_ZREVRANGE,"zrevrange",	"zrrange",		REPLY_MULTI_BULK},
	{STRATEGY_ZADD,		"zadd",			"redis_zadd", 		REPLY_INT},
	{STRATEGY_ZINCRBY,	"zincrby",		"redis_zincr", 		REPLY_BULK},
	{STRATEGY_ZRANGEBYSCORE,	"zrangebyscore",	"zscan",	REPLY_MULTI_BULK},
	{STRATEGY_ZREVRANGEBYSCORE,	"zrevrangebyscore",	"zrscan",	REPLY_MULTI_BULK},

	{STRATEGY_AUTO,		"lpush",		"qpush_front", 		REPLY_INT},
	{STRATEGY_AUTO,		"rpush",		"qpush_back", 		REPLY_INT},
	{STRATEGY_AUTO,		"lpop",			"qpop_front", 		REPLY_BULK},
	{STRATEGY_AUTO,		"rpop",			"qpop_back", 		REPLY_BULK},
	{STRATEGY_AUTO, 	"llen",			"qsize",		REPLY_INT},
	{STRATEGY_AUTO, 	"lsize",		"qsize",		REPLY_INT},
	{STRATEGY_AUTO,		"lindex",		"qget", 		REPLY_BULK},
	{STRATEGY_AUTO,		"lset",		    "qset", 			REPLY_STATUS},
	{STRATEGY_AUTO,		"lrange",		"qslice",		REPLY_MULTI_BULK},
	{STRATEGY_AUTO,		"ltrim",		"redis_ltrim",		REPLY_STATUS},
	{STRATEGY_AUTO,		"lrem",			"redis_lrem",		REPLY_INT},
	{STRATEGY_AUTO,		"linsert",		"redis_linsert",	REPLY_INT},
	{STRATEGY_AUTO,		"blpop",		"redis_blpop",		REPLY_MULTI_BULK},
	{STRATEGY_AUTO,		"brpop",		"redis_brpop",		REPLY_MULTI_BULK},

	{STRATEGY_AUTO,		"multi",		"redis_multi",		REPLY_STATUS},
	{STRATEGY_AUTO,		"exec",			"redis_exec",		REPLY_MULTI_BULK},
	{STRATEGY_AUTO,		"discard",		"redis_discard",	REPLY_STATUS},
	{STRATEGY_AUTO,		"watch",		"redis_watch",		REPLY_STATUS},
	{STRATEGY_AUTO,		"unwatch",		"redis_unwatch",	REPLY_STATUS},

	{STRATEGY_AUTO,		"dbsize",		"dbsize",		REPLY_INT},
	{STRATEGY_AUTO,		"flushdb",		"flushdb",		REPLY_STATUS},
	{STRATEGY_AUTO,		"flushall",		"flushdb",		REPLY_STATUS},
	{STRATEGY_AUTO,		"compact",		"compact",		REPLY_STATUS},
	{STRATEGY_AUTO,		"version",		"version",		REPLY_BULK},
	{STRATEGY_AUTO,		"clear_binlog",		"clear_binlog",		REPLY_STATUS},
	{STRATEGY_AUTO,		"info",			"redis_info",		REPLY_BULK},
	{STRATEGY_AUTO,		"select",		"redis_select",		REPLY_STATUS},
	{STRATEGY_AUTO,		"client",		"redis_client",		REPLY_STATUS},
	{STRATEGY_AUTO,		"command",		"redis_command",	REPLY_MULTI_BULK},

	// answers that are produced by the protocol layer itself
	{STRATEGY_AUTO,		"redis_queued",		"redis_queued",		REPLY_STATUS_VAL},
	{STRATEGY_AUTO,		"redis_syntax_error",	"redis_syntax_error",	REPLY_STATUS},
	{STRATEGY_AUTO,		"redis_unknown_command","redis_unknown_command",REPLY_STATUS},

	{STRATEGY_AUTO, 	NULL,			NULL,			0}
};

static void init_cmd_table(){
	if(inited){
		return;
	}
	inited = true;

	RedisCommand_raw *def = &cmds_raw[0];
	while(def->redis_cmd != NULL){
		RedisRequestDesc desc;
		desc.strategy = def->strategy;
		desc.redis_cmd = def->redis_cmd;
		desc.ssdb_cmd = def->ssdb_cmd;
		desc.reply_type = def->reply_type;
		cmd_table[desc.redis_cmd] = desc;
		def += 1;
	}
}

const RedisRequestDesc* redis_find_desc(const std::string &cmd){
	init_cmd_table();
	std::map<std::string, RedisRequestDesc>::iterator it = cmd_table.find(cmd);
	if(it == cmd_table.end()){
		return NULL;
	}
	return &(it->second);
}

std::string redis_format_resp(const RedisRequestDesc *desc,
		const std::vector<std::string> &args,
		const std::vector<std::string> &resp)
{
	std::string out;
	if(resp.empty()){
		return out;
	}
	if(resp[0] == "raw"){
		// the command built its own answer, e.g. a nested array
		if(resp.size() >= 2){
			out.append(resp[1]);
		}
		return out;
	}
	if(resp[0] != "ok"){
		if(resp[0] == "error" || resp[0] == "fail" || resp[0] == "client_error"){
			out.append("-ERR ");
			if(resp.size() >= 2){
				out.append(resp[1]);
			}
			out.append("\r\n");
		}else if(resp[0] == "not_found"){
			out.append("$-1\r\n");
		}else if(resp[0] == "noauth"){
			out.append("-NOAUTH ");
			if(resp.size() >= 2){
				out.append(resp[1]);
			}
			out.append("\r\n");
		}else{
			out.append("-ERR server error\r\n");
		}
		return out;
	}

	// not a mapped command
	if(desc == NULL){
		char buf[32];
		snprintf(buf, sizeof(buf), "*%d\r\n", (int)resp.size() - 1);
		out.append(buf);
		for(int i=1; i<(int)resp.size(); i++){
			const std::string &val = resp[i];
			snprintf(buf, sizeof(buf), "$%d\r\n", (int)val.size());
			out.append(buf);
			out.append(val);
			out.append("\r\n");
		}
		return out;
	}

	if(desc->strategy == STRATEGY_PING){
		out.append("+PONG\r\n");
		return out;
	}
	if(desc->reply_type == REPLY_STATUS){
		out.append("+OK\r\n");
		return out;
	}
	if(desc->reply_type == REPLY_STATUS_VAL){
		out.append("+");
		if(resp.size() >= 2){
			out.append(resp[1]);
		}else{
			out.append("OK");
		}
		out.append("\r\n");
		return out;
	}
	if(desc->reply_type == REPLY_BULK){
		if(resp.size() >= 2){
			const std::string &val = resp[1];
			char buf[32];
			snprintf(buf, sizeof(buf), "$%d\r\n", (int)val.size());
			out.append(buf);
			out.append(val);
			out.append("\r\n");
		}else{
			out.append("$0\r\n");
		}
		return out;
	}
	if(desc->reply_type == REPLY_INT){
		if(resp.size() >= 2){
			const std::string &val = resp[1];
			out.append(":");
			out.append(val);
			out.append("\r\n");
		}else{
			out.append("$0\r\n");
		}
		return out;
	}
	if(desc->strategy == STRATEGY_MGET || desc->strategy == STRATEGY_HMGET){
		if(resp.size() % 2 != 1){
			out.append("*0");
			return out;
		}
		char buf[32];
		std::vector<std::string>::const_iterator req_it, resp_it;
		if(desc->strategy == STRATEGY_MGET){
			req_it = args.begin() + 1;
			snprintf(buf, sizeof(buf), "*%d\r\n", (int)args.size() - 1);
		}else{
			req_it = args.begin() + 2;
			snprintf(buf, sizeof(buf), "*%d\r\n", (int)args.size() - 2);
		}
		out.append(buf);

		resp_it = resp.begin() + 1;

		while(req_it != args.end()){
			const std::string &req_key = *req_it;
			req_it ++;
			if(resp_it == resp.end()){
				out.append("$-1\r\n");
				continue;
			}
			const std::string &resp_key = *resp_it;
			if(req_key != resp_key){
				out.append("$-1\r\n");
				// loop until we find value to the requested key
				continue;
			}

			const std::string &val = *(resp_it + 1);
			snprintf(buf, sizeof(buf), "$%d\r\n", (int)val.size());
			out.append(buf);
			out.append(val);
			out.append("\r\n");

			resp_it += 2;
		}

		return out;
	}

	if(desc->reply_type == REPLY_MULTI_BULK){
		bool withscores = true;
		if(desc->strategy == STRATEGY_ZRANGE || desc->strategy == STRATEGY_ZREVRANGE){
			if(args.size() < 5 || args[4] != "withscores"){
				withscores = false;
			}
		}
		if(desc->strategy == STRATEGY_ZRANGEBYSCORE || desc->strategy == STRATEGY_ZREVRANGEBYSCORE){
			if(args.empty() || args[args.size() - 1] != "withscores"){
				withscores = false;
			}
		}
		{
			char buf[32];
			if(withscores){
				snprintf(buf, sizeof(buf), "*%d\r\n", (int)resp.size() - 1);
			}else{
				snprintf(buf, sizeof(buf), "*%d\r\n", ((int)resp.size() - 1)/2);
			}
			out.append(buf);
		}
		for(int i=1; i<(int)resp.size(); i++){
			const std::string &val = resp[i];
			char buf[32];
			snprintf(buf, sizeof(buf), "$%d\r\n", (int)val.size());
			out.append(buf);
			out.append(val);
			out.append("\r\n");
			if(!withscores){
				i += 1;
			}
		}
		return out;
	}

	out.append("-ERR server error\r\n");
	return out;
}

void RedisLink::queue_multi(const RedisRequestDesc *desc, const std::vector<std::string> &args){
	RedisReplyCtx ctx;
	ctx.desc = desc;
	ctx.args = args;
	Locking l(&ctx_mutex);
	multi_queue.push_back(ctx);
}

bool RedisLink::take_exec_queue(std::vector<RedisReplyCtx> *out){
	Locking l(&ctx_mutex);
	if(exec_queues.empty()){
		return false;
	}
	*out = exec_queues.front();
	exec_queues.pop_front();
	return true;
}

bool RedisLink::is_in_multi(){
	Locking l(&ctx_mutex);
	return in_multi;
}

int RedisLink::convert_req(){
	init_cmd_table();

	this->req_desc = NULL;

	std::map<std::string, RedisRequestDesc>::iterator it = cmd_table.find(cmd);
	if(it == cmd_table.end()){
		/*
		 * An unknown command used to be passed to ssdb and answered with a
		 * generic array, which gave a wrong reply type for every ssdb command
		 * that is not a plain list of values. It is rejected now.
		 */
		recv_string.push_back("redis_unknown_command");
		recv_string.push_back(cmd);
		this->req_desc = redis_find_desc("redis_unknown_command");
		return 0;
	}
	const RedisRequestDesc *desc = &(it->second);

	// MULTI / EXEC state machine
	if(cmd == "multi" || cmd == "exec" || cmd == "discard"
			|| cmd == "watch" || cmd == "unwatch")
	{
		return this->convert_multi(desc);
	}

	int ret = this->convert_args(desc);
	if(ret != 0){
		return ret;
	}

	if(this->is_in_multi()){
		queue_multi(desc, recv_string);
		recv_string.clear();
		recv_string.push_back("redis_queued");
		this->req_desc = redis_find_desc("redis_queued");
		return 0;
	}
	this->req_desc = desc;
	return 0;
}

/*
 * Converts the arguments of a Redis command into the arguments of the ssdb
 * command that executes it.
 */
int RedisLink::convert_args(const RedisRequestDesc *desc){
	recv_string.clear();
	recv_string.push_back(desc->ssdb_cmd);

	if(desc->strategy == STRATEGY_HKEYS
			||  desc->strategy == STRATEGY_HVALS
	){
		if(recv_bytes.size() == 2){
			recv_string.push_back(recv_bytes[1].String());
			recv_string.push_back("");
			recv_string.push_back("");
			recv_string.push_back("2000000000");
		}
		return 0;
	}
	if(desc->strategy == STRATEGY_SETEX){
		if(recv_bytes.size() != 4){
			return this->syntax_error("wrong number of arguments for 'setex'");
		}
		recv_string.push_back(recv_bytes[1].String());
		recv_string.push_back(recv_bytes[3].String());
		recv_string.push_back(recv_bytes[2].String());
		return 0;
	}
	if(desc->strategy == STRATEGY_ZADD){
		if(recv_bytes.size() < 4 || (recv_bytes.size() - 2) % 2 != 0){
			return this->syntax_error("wrong number of arguments for 'zadd'");
		}
		recv_string.push_back(recv_bytes[1].String());
		for(int i=2; i<=(int)recv_bytes.size()-2; i+=2){
			recv_string.push_back(recv_bytes[i+1].String());
			/* the score is checked by redis_zadd, it is passed as text so that
			 * a fractional score is rejected instead of being truncated */
			recv_string.push_back(recv_bytes[i].String());
		}
		return 0;
	}
	if(desc->strategy == STRATEGY_ZINCRBY){
		if(recv_bytes.size() != 4){
			return this->syntax_error("wrong number of arguments for 'zincrby'");
		}
		recv_string.push_back(recv_bytes[1].String());
		recv_string.push_back(recv_bytes[3].String());
		recv_string.push_back(recv_bytes[2].String());
		return 0;
	}
	if(desc->strategy == STRATEGY_REMRANGEBYRANK
		|| desc->strategy == STRATEGY_REMRANGEBYSCORE)
	{
		if(recv_bytes.size() < 4){
			return this->syntax_error("wrong number of arguments");
		}
		recv_string.push_back(recv_bytes[1].String());
		recv_string.push_back(recv_bytes[2].String());
		recv_string.push_back(recv_bytes[3].String());
		return 0;
	}
	if(desc->strategy == STRATEGY_ZRANGE || desc->strategy == STRATEGY_ZREVRANGE){
		if(recv_bytes.size() < 4){
			return this->syntax_error("wrong number of arguments");
		}
		std::string zcmd = "redis_";
		zcmd += desc->ssdb_cmd;

		recv_string.clear();
		recv_string.push_back(zcmd);
		recv_string.push_back(recv_bytes[1].String());
		recv_string.push_back(recv_bytes[2].String());
		recv_string.push_back(recv_bytes[3].String());
		if(recv_bytes.size() >= 5){
			std::string s = recv_bytes[4].String();
			strtolower(&s);
			if(s != "withscores"){
				return this->syntax_error("syntax error");
			}
			recv_string.push_back(s);
		}
		return 0;
	}
	if(desc->strategy == STRATEGY_ZRANGEBYSCORE || desc->strategy == STRATEGY_ZREVRANGEBYSCORE){
		bool rev = (desc->strategy == STRATEGY_ZREVRANGEBYSCORE);
		if(recv_bytes.size() < 4){
			return this->syntax_error("wrong number of arguments");
		}
		std::string name = recv_bytes[1].String();
		std::string smin = recv_bytes[2].String();
		std::string smax = recv_bytes[3].String();
		std::string withscores, offset, count;
		bool after_limit = false;
		for(int i=4; i<(int)recv_bytes.size(); i++){
			std::string s = recv_bytes[i].String();
			if(after_limit){
				if(offset.empty()){
					offset = s;
					continue;
				}else{
					count = s;
					after_limit = false;
					continue;
				}
			}
			std::string lower = s;
			strtolower(&lower);
			if(lower == "withscores"){
				withscores = lower;
			}else if(lower == "limit"){
				after_limit = true;
			}else{
				return this->syntax_error("syntax error");
			}
		}

		std::string ssdb_min, ssdb_max;
		if(zrange_bound(smin, true, rev, &ssdb_min) != 0){
			return this->syntax_error("min or max is not a float");
		}
		if(zrange_bound(smax, false, rev, &ssdb_max) != 0){
			return this->syntax_error("min or max is not a float");
		}

		// the native zscan takes (name, key, score_start, score_end,
		// limit, offset, withscores)
		recv_string.clear();
		recv_string.push_back(desc->ssdb_cmd);
		recv_string.push_back(name);
		recv_string.push_back("");
		recv_string.push_back(ssdb_min);
		recv_string.push_back(ssdb_max);
		recv_string.push_back(count.empty()? "2000000000" : count);
		recv_string.push_back(offset.empty()? "0" : offset);
		recv_string.push_back(withscores);
		return 0;
	}

	for(int i=1; i<(int)recv_bytes.size(); i++){
		recv_string.push_back(recv_bytes[i].String());
	}
	return 0;
}

/*
 * Turns a score bound of ZRANGEBYSCORE into a bound of ssdb, whose scores are
 * integers. A fractional bound is rounded inwards so that the selected range
 * is the same as in redis.
 */
int RedisLink::zrange_bound(const std::string &bound, bool is_min, bool rev, std::string *out){
	std::string s = bound;
	strtolower(&s);
	if(s == "-inf" || s == "+inf" || s == "-" || s == "+"){
		out->clear();
		return 0;
	}
	bool exclusive = false;
	if(!s.empty() && s[0] == '('){
		exclusive = true;
		s = s.substr(1);
	}
	if(s.empty()){
		return -1;
	}
	char *end = NULL;
	double d = strtod(s.c_str(), &end);
	if(end == s.c_str() || (end != NULL && *end != '\0')){
		return -1;
	}
	// lower bound: the smallest integer that is >=  d (or > d)
	// upper bound: the largest  integer that is <=  d (or < d)
	bool lower = is_min;
	if(rev){
		// the arguments of ZREVRANGEBYSCORE are given as max, min
		lower = !lower;
	}
	double v;
	if(lower){
		v = exclusive? floor(d) + 1 : ceil(d);
	}else{
		v = exclusive? ceil(d) - 1 : floor(d);
	}
	if(v > 9223372036854775807.0){
		v = 9223372036854775807.0;
	}
	if(v < -9223372036854775808.0){
		v = -9223372036854775808.0;
	}
	char buf[32];
	snprintf(buf, sizeof(buf), "%.0f", v);
	out->assign(buf);
	return 0;
}

int RedisLink::syntax_error(const char *msg){
	recv_string.clear();
	recv_string.push_back("redis_syntax_error");
	if(msg){
		recv_string.push_back(msg);
	}
	this->req_desc = redis_find_desc("redis_syntax_error");
	return 0;
}

int RedisLink::convert_multi(const RedisRequestDesc *desc){
	Locking l(&ctx_mutex);

	if(cmd == "multi"){
		if(in_multi){
			return this->syntax_error("MULTI calls can not be nested");
		}
		in_multi = true;
		multi_queue.clear();
		recv_string.push_back("redis_multi");
		this->req_desc = desc;
		return 0;
	}
	if(cmd == "exec"){
		if(!in_multi){
			return this->syntax_error("EXEC without MULTI");
		}
		/*
		 * The block ends here, at parse time: the commands that follow EXEC
		 * in the same packet must not be queued into the block.
		 */
		in_multi = false;
		exec_queues.push_back(multi_queue);
		multi_queue.clear();
		recv_string.push_back("redis_exec");
		this->req_desc = desc;
		return 0;
	}
	if(cmd == "discard"){
		if(!in_multi){
			return this->syntax_error("DISCARD without MULTI");
		}
		in_multi = false;
		multi_queue.clear();
		recv_string.push_back("redis_discard");
		this->req_desc = desc;
		return 0;
	}
	if(cmd == "watch"){
		if(in_multi){
			return this->syntax_error("WATCH inside MULTI is not allowed");
		}
		recv_string.push_back("redis_watch");
		this->req_desc = desc;
		return 0;
	}
	// unwatch
	recv_string.push_back("redis_unwatch");
	this->req_desc = desc;
	return 0;
}

const std::vector<Bytes>* RedisLink::recv_req(Buffer *input){
	int ret = this->parse_req(input);
	if(ret == -1){
		return NULL;
	}
	if(recv_bytes.empty()){
		if(input->space() == 0){
			input->nice();
			if(input->space() == 0){
				if(input->grow() == -1){
					//log_error("fd: %d, unable to resize input buffer!", this->sock);
					return NULL;
				}
				//log_debug("fd: %d, resize input buffer, %s", this->sock, input->stats().c_str());
			}
		}
		return &recv_bytes;
	}

	cmd = recv_bytes[0].String();
	strtolower(&cmd);

	recv_string.clear();

	this->convert_req();

	/*
	 * The answer is formatted with the description of the command that
	 * produced it, it is remembered under the sequence number of the command.
	 */
	{
		RedisReplyCtx ctx;
		ctx.desc = this->req_desc;
		ctx.args = recv_string;
		Locking l(&ctx_mutex);
		reply_ctx[cur_seq] = ctx;
	}

	// Bytes don't hold memory, so we firstly copy Bytes into string and store
	// in a vector of string, then create Bytes-es prointing to strings
	recv_bytes.clear();
	for(int i=0; i<(int)recv_string.size(); i++){
		std::string *str = &recv_string[i];
		recv_bytes.push_back(Bytes(str->data(), str->size()));
	}

	return &recv_bytes;
}

int RedisLink::send_resp(Buffer *output, const std::vector<std::string> &resp, uint64_t seq){
	/* the command that produced this answer */
	RedisReplyCtx ctx;
	bool has_ctx = false;
	{
		Locking l(&ctx_mutex);
		std::map<uint64_t, RedisReplyCtx>::iterator it = reply_ctx.find(seq);
		if(it != reply_ctx.end()){
			ctx = it->second;
			reply_ctx.erase(it);
			has_ctx = true;
		}
	}
	if(has_ctx){
		std::string out = redis_format_resp(ctx.desc, ctx.args, resp);
		if(!out.empty()){
			output->append(out.data(), out.size());
		}
		return 0;
	}

	/* no command is associated with it, e.g. a message that was sent directly */
	std::string out = redis_format_resp(this->req_desc, this->recv_string, resp);
	if(!out.empty()){
		output->append(out.data(), out.size());
	}
	return 0;
}

int RedisLink::parse_req(Buffer *input){
	recv_bytes.clear();

	int parsed = 0;
	int size = input->size();
	char *ptr = input->data();

	// ignore leading empty lines
	while(size > 0 && (ptr[0] == '\n' || ptr[0] == '\r')){
		ptr ++;
		size --;
		parsed ++;
	}
	//dump(ptr, size);

	if(size == 0){
		// nothing but line breaks: wait for more data
		recv_bytes.clear();
		return 0;
	}

	if(ptr[0] != '*'){
		return -1;
	}

	int num_args = 0;
	while(size > 0){
		char *lf = (char *)memchr(ptr, '\n', size);
		if(lf == NULL){
			break;
		}
		lf += 1;
		size -= (lf - ptr);
		parsed += (lf - ptr);

		// parse the length header; strtol() does not set errno on every
		// error and a stale errno would make valid requests fail
		char *endptr = NULL;
		errno = 0;
		long lval = strtol(ptr + 1, &endptr, 10); // ptr + 1: skip '$' or '*'
		if(errno == ERANGE || endptr == ptr + 1){
			return -1;
		}
		int len = (int)lval;
		ptr = lf;
		if(len < 0){
			return -1;
		}
		if(num_args == 0){
			if(len <= 0){
				return -1;
			}
			if(len > MAX_REDIS_ARGS){
				// the client announced an unreasonable number of arguments
				return -1;
			}
			num_args = len;
			continue;
		}

		if(len > size - 1){
			break;
		}

		recv_bytes.push_back(Bytes(ptr, len));

		ptr += len + 1;
		size -= len + 1;
		parsed += len + 1;
		if(parsed > Link::MAX_PACKET_SIZE){
			// the request is larger than a single packet may hold
			recv_bytes.clear();
			return -1;
		}
		// compatiabl with both CRLF and LF
		if(size > 0 && *ptr == '\n'){
			ptr += 1;
			size -= 1;
			parsed += 1;
		}

		num_args --;
		if(num_args == 0){
			input->decr(parsed);
			return 1;
		}
	}

	recv_bytes.clear();
	return 0;
}
