/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#ifndef NET_REDIS_LINK_H_
#define NET_REDIS_LINK_H_

#include <vector>
#include <string>
#include <map>
#include <deque>
#include "../util/bytes.h"
#include "../util/thread.h"

struct RedisRequestDesc
{
	int strategy;
	std::string redis_cmd;
	std::string ssdb_cmd;
	int reply_type;
};

/*
 * What is needed to format the answer of one command: the description of the
 * command and the arguments it was converted to. Several commands of a
 * connection can be in flight at the same time, so this information has to be
 * kept for every command instead of only for the last parsed one.
 */
struct RedisReplyCtx
{
	const RedisRequestDesc *desc;
	std::vector<std::string> args;

	RedisReplyCtx(){
		desc = NULL;
	}
};

/*
 * Formats an answer of the Redis protocol.
 */
std::string redis_format_resp(const RedisRequestDesc *desc,
		const std::vector<std::string> &args,
		const std::vector<std::string> &resp);

/*
 * The description of a Redis command, NULL if the command is unknown.
 */
const RedisRequestDesc* redis_find_desc(const std::string &cmd);

class RedisLink
{
private:
	std::string cmd;
	const RedisRequestDesc *req_desc;

	std::vector<Bytes> recv_bytes;
	std::vector<std::string> recv_string;
	int parse_req(Buffer *input);
	int convert_req();
	int convert_args(const RedisRequestDesc *desc);
	int convert_multi(const RedisRequestDesc *desc);
	int zrange_bound(const std::string &bound, bool is_min, bool rev, std::string *out);
	int syntax_error(const char *msg);

	/*
	 * The description of every command that was parsed but whose answer was
	 * not sent yet, by the sequence number of the command.
	 */
	Mutex ctx_mutex;
	std::map<uint64_t, RedisReplyCtx> reply_ctx;
	uint64_t cur_seq;

	/* MULTI/EXEC: the commands that are queued until EXEC */
	bool in_multi;
	std::vector<RedisReplyCtx> multi_queue;
	/*
	 * The queues of the EXEC commands that were parsed but not executed yet.
	 * The block ends when EXEC is parsed, not when it is executed, so that a
	 * command that follows EXEC in the same packet is not queued by mistake.
	 */
	std::deque<std::vector<RedisReplyCtx> > exec_queues;

	void queue_multi(const RedisRequestDesc *desc, const std::vector<std::string> &args);

public:
	RedisLink(){
		req_desc = NULL;
		cur_seq = 0;
		in_multi = false;
	}

	// the sequence number the command that is parsed next will get
	void set_cur_seq(uint64_t seq){
		cur_seq = seq;
	}

	// takes the commands of the next EXEC, false if there is none
	bool take_exec_queue(std::vector<RedisReplyCtx> *out);
	bool is_in_multi();

	const std::vector<Bytes>* recv_req(Buffer *input);
	int send_resp(Buffer *output, const std::vector<std::string> &resp, uint64_t seq);
};

#endif
