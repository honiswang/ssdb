/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#ifndef NET_SERVER_H_
#define NET_SERVER_H_

#include "../include.h"
#include <string>
#include <vector>
#include <set>

#include "fde.h"
#include "proc.h"
#include "worker.h"

class Link;
class Config;
class IpFilter;
class Fdevents;

typedef std::vector<Link *> ready_list_t;

class NetworkServer
{
private:
	int tick_interval;
	int status_report_ticks;

	//Config *conf;
	Link *serv_link;
	Fdevents *fdes;

	Link* accept_link();
	int proc_result(ProcJob *job, ready_list_t *ready_list);
	int proc_client_event(const Fdevent *fde, ready_list_t *ready_list);

	int proc(ProcJob *job);

	int num_readers;
	int num_writers;
	int num_slow;
	ProcWorkerPool *writer;
	ProcWorkerPool *reader;
	// pool for slow commands, e.g. zrank
	ProcWorkerPool *slow;
	
	bool readonly;

	NetworkServer();

protected:
	void usage(int argc, char **argv);

public:
	IpFilter *ip_filter;
	void *data;
	ProcMap proc_map;
	int link_count;
	bool need_auth;
    std::set<std::string> passwords;
	double slowlog_timeout; // in ms, but in config file, it's in seconds

	/*
	 * Group commit of the write path: at most group_commit_batch commands
	 * are written to the database with one call, and a command waits at
	 * most group_commit_timeout microseconds for the group to be written
	 * (0 means no limit).
	 */
	int group_commit_batch;
	int group_commit_timeout;
	/*
	 * 0: the client is answered after the group is written to the database.
	 * 1: the client is answered as soon as the command is executed, the
	 *    group is written afterwards. A command that was answered is lost
	 *    when the process crashes before the group is written.
	 */
	int group_commit_ack_immediate;

	~NetworkServer();
	
	// could be called only once
	static NetworkServer* init(const char *conf_file, int num_readers=-1, int num_writers=-1);
	static NetworkServer* init(const Config &conf, int num_readers=-1, int num_writers=-1);
	void serve();
};


#endif
