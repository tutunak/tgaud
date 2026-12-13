-- 013_count_sample_day_end.sql (overview-chart task): an index of the count samples at the end of each UTC day, for
-- the overview's subscribers chart. Additive: one partial index. Runs as the tenant login; the runner owns the
-- transaction.

------------------------------------------------------------------------------------------------------------
-- The last count sample of a UTC day
------------------------------------------------------------------------------------------------------------
-- The chart takes, for every tracked chat and every day it shows, the chat's latest count sample before the next
-- UTC midnight (tgaud.web.subscribers). Through the primary key each of those probes lands on its own leaf page:
-- at 100 chats x 365 days (the chart's "all" span) that is most of a 150 MB index read from disk, about 3 s on the
-- production-sized server (512 MB, shared_buffers 64 MB). The sampler takes one sample per chat every 10 minutes,
-- so a day's latest sample nearly always lies in its last half hour: this index holds only those (about 3 a chat
-- a day, 1/48 of the table) with the count, so the probe is an index-only scan of a small index. The chart falls
-- back to the primary key only for a day without one (the sampler was down at midnight, or as_of cuts the day).
CREATE INDEX count_sample_day_end ON tg.count_sample (chat_id, sampled_at) INCLUDE (reported)
  WHERE (sampled_at AT TIME ZONE 'UTC')::time >= '23:30'::time;
COMMENT ON INDEX tg.count_sample_day_end IS
  'Count samples of the last half hour of a UTC day, with the count: the subscribers chart''s end-of-day probe '
  '(tgaud.web.subscribers), which falls back to the primary key for a day without one.';
