/*
Copyright (c) 2012-2014 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
#ifndef SSDB_BINLOG_H_
#define SSDB_BINLOG_H_

#include <string>
#include <atomic>
#include <map>
#include <vector>
#include "leveldb/db.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/write_batch.h"
#include "../util/thread.h"
#include "../util/bytes.h"


class Binlog{
private:
	std::string buf;
	static const unsigned int HEADER_LEN = sizeof(uint64_t) + 2;
public:
	Binlog(){}
	Binlog(uint64_t seq, char type, char cmd, const leveldb::Slice &key);

	int load(const Bytes &s);
	int load(const leveldb::Slice &s);
	int load(const std::string &s);

	uint64_t seq() const;
	char type() const;
	char cmd() const;
	const Bytes key() const;

	const char* data() const{
		return buf.data();
	}
	int size() const{
		return (int)buf.size();
	}
	const std::string repr() const{
		return this->buf;
	}
	std::string dumps() const;
};

/*
 * A write that was handed over to the database but is not flushed yet.
 * The commands of a group see the writes of the commands before them
 * through this overlay, so that read-modify-write commands (incr, hset,
 * qpush, ...) stay correct while the group is being collected.
 */
struct PendingWrite{
	uint64_t version;
	bool deleted;
	std::string value;
	PendingWrite() : version(0), deleted(false){}
};

// circular queue
class BinlogQueue{
private:
	leveldb::DB *db;
	// min_seq_ and last_seq are read by the clean-up thread without holding
	// the mutex, so they have to be atomic.
	std::atomic<uint64_t> min_seq_;
	std::atomic<uint64_t> last_seq;
	uint64_t tran_seq;
	uint64_t tran_seq_base;
	bool tran_committed;
	int capacity;
	leveldb::WriteBatch batch;
	bool sync;

	// --- group commit ---
	// the writes of all the commands that are not flushed yet
	leveldb::WriteBatch group_batch;
	// the not yet flushed writes, indexed by key
	std::map<std::string, PendingWrite> overlay;
	// the writes of the command that is running
	std::map<std::string, PendingWrite> cmd_writes;
	uint64_t group_seq;
	uint64_t group_version;
	uint64_t flushed_version;
	// number of commands that are waiting to be flushed
	std::atomic<int> pending_count;
	// protects the overlay, it is read by the reader threads
	Mutex overlay_mutex;

	volatile bool thread_quit;
	static void* log_clean_thread_func(void *arg);
	int del(uint64_t seq);
	// [start, end] includesive
	int del_range(uint64_t start, uint64_t end);

	void clean_obsolete_binlogs();
	void merge();
	bool enabled;
public:
	Mutex mutex;

	BinlogQueue(leveldb::DB *db, bool enabled=true, int capacity=20000000, bool sync=false);
	~BinlogQueue();
	void begin();
	void rollback();
	leveldb::Status commit();
	// leveldb put
	void Put(const leveldb::Slice& key, const leveldb::Slice& value);
	// leveldb delete
	void Delete(const leveldb::Slice& key);
	void add_log(char type, char cmd, const leveldb::Slice &key);
	void add_log(char type, char cmd, const std::string &key);

	int get(uint64_t seq, Binlog *log) const;
	int update(uint64_t seq, char type, char cmd, const std::string &key);

	void flush();

	/** @returns
	 1 : log.seq greater than or equal to seq
	 0 : not found
	 -1: error
	 */
	int find_next(uint64_t seq, Binlog *log) const;
	int find_min(Binlog *log) const;
	int find_last(Binlog *log) const;

	uint64_t min_seq() const{
		return min_seq_.load();
	}
	uint64_t max_seq() const{
		return last_seq.load();
	}

	// --- group commit ---

	/*
	 * Writes the collected group to the database with a single call. It has
	 * to be called before the clients of the group get their answer, so that
	 * an acknowledged write is never lost.
	 * It must not be called while a transaction is running.
	 */
	leveldb::Status flush_group();

	// number of commands that are not flushed yet
	int pending() const{
		return pending_count.load();
	}

	/*
	 * Reads a key. The not yet flushed writes take precedence over the
	 * content of the database, so that a command sees the effect of the
	 * commands that were executed before it.
	 * @returns 1 : found, 0 : not found, -1 : error
	 */
	int read(const std::string &key, std::string *val);

	/*
	 * Looks the key up in the not yet flushed writes only.
	 * @returns 1 : found, 0 : deleted, -1 : not pending
	 */
	int get_pending(const std::string &key, std::string *val);

	std::string stats() const;
};

class Transaction{
private:
	BinlogQueue *logs;
public:
	Transaction(BinlogQueue *logs){
		this->logs = logs;
		logs->mutex.lock();
		logs->begin();
	}

	~Transaction(){
		// it is safe to call rollback after commit
		logs->rollback();
		logs->mutex.unlock();
	}
};


#endif
