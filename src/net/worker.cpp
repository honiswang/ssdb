/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#include "worker.h"
#include "link.h"
#include "proc.h"
#include "../util/log.h"
#include "../include.h"
#include "../serv.h"

ProcWorker::ProcWorker(const std::string &name, Pool *pool){
	this->name = name;
	this->pool = pool;
	this->is_writer = (name == "writer");
	this->ack_immediate = false;
	this->net = NULL;
}

void ProcWorker::init(){
	log_debug("%s %d init", this->name.c_str(), this->id);
}

bool ProcWorker::batch_mode(){
	return this->is_writer;
}

void ProcWorker::execute(ProcJob *job){
	const Request *req = job->req;

	proc_t p = job->cmd->proc;
	job->time_wait = 1000 * (microtime() - job->stime);
	job->result = (*p)(job->serv, job->link, *req, &job->resp);
	job->time_proc = 1000 * (microtime() - job->stime) - job->time_wait;
}

void ProcWorker::send_response(ProcJob *job){
	/*
	 * The answers of a connection are sent in the order of the commands,
	 * they may be executed by different threads.
	 */
	if(job->link->add_output(job->seq, job->resp.resp) < 0){
		log_debug("write failed: %s", strerror(errno));
		job->result = PROC_ERROR;
	}
}

void ProcWorker::flush_pending(){
	SSDBServer *serv = (SSDBServer *)this->net->data;
	leveldb::Status s = serv->ssdb->binlogs->flush_group();
	if(!s.ok()){
		log_error("flush group failed: %s", s.ToString().c_str());
	}
}

void ProcWorker::flush_and_reply(){
	// the pending jobs know the server they belong to
	SSDBServer *serv = (SSDBServer *)pending_jobs[0]->serv->data;
	leveldb::Status s = serv->ssdb->binlogs->flush_group();

	for(size_t i=0; i<pending_jobs.size(); i++){
		ProcJob *job = pending_jobs[i];
		if(s.ok()){
			send_response(job);
		}else{
			// the group could not be written, the clients must not be told
			// that their write succeeded
			log_error("flush group failed: %s", s.ToString().c_str());
			job->result = PROC_ERROR;
		}
		this->pool->push_result(job);
	}
	pending_jobs.clear();
}

void ProcWorker::on_idle(){
	// no new command arrived, write the commands that are still waiting
	if(this->is_writer && this->net != NULL){
		flush_pending();
	}
}

int ProcWorker::proc(ProcJob *job){
	if(!this->is_writer){
		// the readers answer right away
		execute(job);
		send_response(job);
		return 0;
	}

	/*
	 * The writer collects the commands that are already queued and writes
	 * them to the database with a single call.
	 *
	 * By default the clients are answered after the write, so that an
	 * acknowledged write is never lost. With "ack: immediate" the client is
	 * answered as soon as the command was executed, which lets one
	 * connection keep sending while the group is still being collected.
	 */
	this->net = job->serv;
	this->ack_immediate = (job->serv->group_commit_ack_immediate != 0);
	int max_batch = job->serv->group_commit_batch;
	int64_t timeout = job->serv->group_commit_timeout;
	double group_start = microtime();

	if(this->ack_immediate){
		/*
		 * The job is given back right away, so that the connection is read
		 * again while the group is still waiting to be written.
		 */
		execute(job);
		send_response(job);
		this->pool->push_result(job);

		int batch = 1;
		bool group_full = (batch >= max_batch);
		bool timed_out = (timeout > 0 && (microtime() - group_start) * 1000000.0 >= timeout);

		ProcJob *extra = NULL;
		while(!group_full && !timed_out && this->pool->try_pop_job(&extra)){
			execute(extra);
			send_response(extra);
			this->pool->push_result(extra);
			batch ++;

			group_full = (batch >= max_batch);
			// a slow command must not hold the group indefinitely
			timed_out = (timeout > 0 && (microtime() - group_start) * 1000000.0 >= timeout);
		}

		if(group_full || timed_out){
			flush_pending();
		}
		return 0;
	}

	// the answer is sent after the group was written
	execute(job);
	pending_jobs.push_back(job);

	bool group_full = ((int)pending_jobs.size() >= max_batch);
	bool timed_out = (timeout > 0 && (microtime() - group_start) * 1000000.0 >= timeout);

	ProcJob *extra = NULL;
	while(!group_full && !timed_out && this->pool->try_pop_job(&extra)){
		execute(extra);
		pending_jobs.push_back(extra);

		group_full = ((int)pending_jobs.size() >= max_batch);
		// a slow command must not hold the group indefinitely
		timed_out = (timeout > 0 && (microtime() - group_start) * 1000000.0 >= timeout);
	}

	if(group_full || timed_out || !this->pool->has_pending_job()){
		flush_and_reply();
	}
	return 0;
}
