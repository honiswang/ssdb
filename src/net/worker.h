/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#ifndef NET_WORKER_H_
#define NET_WORKER_H_

#include <string>
#include <vector>
#include "../util/thread.h"
#include "proc.h"

// WARN: pipe latency is about 20 us, it is really slow!

// the defaults for the group commit of the write path
#define GROUP_COMMIT_BATCH		64
// in microseconds, 0 means no limit
#define GROUP_COMMIT_TIMEOUT	1000

class ProcWorker : public WorkerPool<ProcWorker, ProcJob *>::Worker{
public:
	typedef WorkerPool<ProcWorker, ProcJob *> Pool;

	ProcWorker(const std::string &name, Pool *pool);
	~ProcWorker(){}
	void init();
	int proc(ProcJob *job);

	// the writer collects the commands in a group and writes them to the
	// database with a single call
	bool batch_mode();

private:
	// runs the command, the answer is not sent yet
	void execute(ProcJob *job);
	// writes the collected group to the database and answers the clients
	void flush_and_reply();
	void send_response(ProcJob *job);

	bool is_writer;
	std::vector<ProcJob *> pending_jobs;
};

typedef WorkerPool<ProcWorker, ProcJob *> ProcWorkerPool;

#endif
