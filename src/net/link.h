/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#ifndef NET_LINK_H_
#define NET_LINK_H_

#include <vector>
#include <map>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "../util/bytes.h"
#include "../util/thread.h"

#include "link_redis.h"

struct ProcJob;

class Link{
	private:
		int sock;
		bool noblock_;
		bool error_;
		bool ipv4;
		std::vector<Bytes> recv_data;

		RedisLink *redis;
	public:
		const static int MAX_PACKET_SIZE = 128 * 1024 * 1024;

		char remote_ip[INET6_ADDRSTRLEN];
		int remote_port;

		bool auth;
		bool ignore_key_range;

		// number of jobs that are still running for this link. The link must
		// not be deleted while a job is running, it would still use it.
		int pending_jobs;
		/*
		 * pending_writes:  jobs running in the writer pool, which executes
		 *                  one command after the other.
		 * pending_reads:   jobs running in the reader or the slow pool,
		 *                  which execute several commands at the same time.
		 * A connection may only be read ahead while pending_reads is zero,
		 * otherwise a later write could overtake an earlier read.
		 */
		int pending_writes;
		int pending_reads;
		/*
		 * A write that was parsed while reads of this connection are still
		 * running. It is dispatched when they are finished, so that it can
		 * not overtake them.
		 */
		ProcJob *deferred_job;

		Buffer *input;
		Buffer *output;

		/*
		 * The output is written by the worker that executed the command and
		 * by the event loop, when the socket was full. Several commands of
		 * the same connection can be in flight, so the buffer needs a lock.
		 */
		Mutex output_mutex;

		/*
		 * The commands of a connection may be executed by different threads
		 * and may finish in a different order than they were sent. Their
		 * answers are collected here and sent in the order of the commands.
		 */
		uint64_t next_job_seq;
		uint64_t next_output_seq;
		std::map<uint64_t, std::vector<std::string> > pending_output;
		
		double create_time;
		double active_time;

		Link(bool is_server=false);
		~Link();
		void close();
		void nodelay(bool enable=true);
		// noblock(true) is supposed to corperate with IO Multiplex,
		// otherwise, flush() may cause a lot unneccessary write calls.
		void noblock(bool enable=true);
		void keepalive(bool enable=true);

		int fd() const{
			return sock;
		}
		bool error() const{
			return error_;
		}
		void mark_error(){
			error_ = true;
		}

		static Link* connect(const char *ip, int port);
		static Link* listen(const char *ip, int port);
		Link* accept();

		// read network data info buffer
		int read();
		int write();
		// writes the buffered data, the caller has to hold output_mutex
		int write_output();
		// flush buffered data to network
		// REQUIRES: nonblock
		int flush();

		/**
		 * parse received data, and return -
		 * NULL: error
		 * empty vector: recv not ready
		 * vector<Bytes>: recv ready
		 */
		const std::vector<Bytes>* recv();
		// wait until a response received.
		const std::vector<Bytes>* response();

		// need to call flush to ensure all data has flush into network
		int send(const std::vector<std::string> &packet);
		int send(const std::vector<Bytes> &packet);
		int send(const Bytes &s1);
		int send(const Bytes &s1, const Bytes &s2);
		int send(const Bytes &s1, const Bytes &s2, const Bytes &s3);
		int send(const Bytes &s1, const Bytes &s2, const Bytes &s3, const Bytes &s4);
		int send(const Bytes &s1, const Bytes &s2, const Bytes &s3, const Bytes &s4, const Bytes &s5);

		// stores the answer of a command and sends the answers in the order
		// of the commands
		int add_output(uint64_t seq, const std::vector<std::string> &packet);
		// appends the answer to the output buffer, the caller has to hold
		// output_mutex
		int append_output(uint64_t seq, const std::vector<std::string> &packet);

		// the state of the Redis protocol of this connection, NULL if the
		// connection never sent a Redis command
		RedisLink* redis_link(){
			return redis;
		}

		const std::vector<Bytes>* last_recv(){
			return &recv_data;
		}
		
		/** these methods will send a request to the server, and wait until a response received.
		 * @return
		 * NULL: error
		 * vector<Bytes>: response ready
		 */
		const std::vector<Bytes>* request(const Bytes &s1);
		const std::vector<Bytes>* request(const Bytes &s1, const Bytes &s2);
		const std::vector<Bytes>* request(const Bytes &s1, const Bytes &s2, const Bytes &s3);
		const std::vector<Bytes>* request(const Bytes &s1, const Bytes &s2, const Bytes &s3, const Bytes &s4);
		const std::vector<Bytes>* request(const Bytes &s1, const Bytes &s2, const Bytes &s3, const Bytes &s4, const Bytes &s5);
};

#endif
