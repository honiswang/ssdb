/*
Copyright (c) 2012-2018 The SSDB Authors. All rights reserved.
Use of this source code is governed by a BSD-style license that can be
found in the LICENSE file.
*/
/*
 * The commands of the Redis protocol layer. They exist because a Redis
 * command does not always mean the same as the ssdb command it is named
 * after, e.g. DEL of a hash, or EXPIRE on a zset.
 */
#include "serv.h"
#include "net/proc.h"
#include "net/server.h"

DEF_PROC(redis_set);
DEF_PROC(redis_setnx);
DEF_PROC(redis_append);
DEF_PROC(redis_setrange);
DEF_PROC(redis_incrbyfloat);
DEF_PROC(redis_exists);
DEF_PROC(redis_del);
DEF_PROC(redis_type);
DEF_PROC(redis_expire);
DEF_PROC(redis_pexpire);
DEF_PROC(redis_expireat);
DEF_PROC(redis_pexpireat);
DEF_PROC(redis_persist);
DEF_PROC(redis_ttl);
DEF_PROC(redis_pttl);
DEF_PROC(redis_keys);
DEF_PROC(redis_scan);

DEF_PROC(redis_hset);
DEF_PROC(redis_hsetnx);
DEF_PROC(redis_hscan);

DEF_PROC(redis_zadd);
DEF_PROC(redis_zincr);
DEF_PROC(redis_zscan);
DEF_PROC(redis_zpopmin);
DEF_PROC(redis_zpopmax);
DEF_PROC(redis_zrandmember);

DEF_PROC(redis_ltrim);
DEF_PROC(redis_lrem);
DEF_PROC(redis_linsert);
DEF_PROC(redis_blpop);
DEF_PROC(redis_brpop);

DEF_PROC(redis_multi);
DEF_PROC(redis_exec);
DEF_PROC(redis_discard);
DEF_PROC(redis_watch);
DEF_PROC(redis_unwatch);
DEF_PROC(redis_queued);
DEF_PROC(redis_syntax_error);
DEF_PROC(redis_unknown_command);

DEF_PROC(redis_echo);
DEF_PROC(redis_select);
DEF_PROC(redis_quit);
DEF_PROC(redis_client);
DEF_PROC(redis_command);
DEF_PROC(redis_info);
