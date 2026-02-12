|=================================================================|
|========================== BATCH VIEWS ==========================|

SELECT * FROM tweets;

---Tweets per day---

CREATE OR REPLACE VIEW batch_tweets_per_day AS
SELECT
    DATE(created_at) AS day,
    COUNT(*) AS tweet_count
FROM tweets
GROUP BY DATE(created_at)
ORDER BY day;

SELECT * FROM batch_tweets_per_day;



---Top 10 used words---

CREATE OR REPLACE VIEW batch_top_10_words AS
SELECT
    word,
    COUNT(*) AS frequency
FROM (
    SELECT
        LOWER(word) AS word
    FROM tweets,
         regexp_split_to_table(
             regexp_replace(text, 'https?://\S+', '', 'g'),
             '\s+'
         ) AS word
) t
WHERE word ~ '^[a-z]+$'
  AND LENGTH(word) > 2
  AND word NOT IN (
      'the','to','of','and','for','with','that','this','have','from','were',
      'was','are','but','not','you','your','they','their','has','had'
  )
GROUP BY word
ORDER BY frequency DESC
LIMIT 10;


SELECT * FROM batch_top_10_words;



---Biden vs Trump mentions---

CREATE OR REPLACE VIEW batch_biden_vs_trump AS
SELECT
    CASE
        WHEN LOWER(text) LIKE '%biden%' THEN 'Biden'
        WHEN LOWER(text) LIKE '%trump%' THEN 'Trump'
    END AS person,
    COUNT(*) AS mentions
FROM tweets
WHERE LOWER(text) LIKE '%biden%'
   OR LOWER(text) LIKE '%trump%'
GROUP BY person;


SELECT * FROM batch_biden_vs_trump;


|==================================================================|
|========================== STREAM VIEWS ==========================|

SELECT id, "text", created_at, author_id
FROM public.tweets_stream;


DELETE FROM tweets_stream
WHERE created_at < '2026-01-01';


DELETE FROM tweets_stream
WHERE author_id IN (
    'u_abc',
    'u_cnn',
    'u_fox',
    'u_nbc',
    'u_cbs'
);


SELECT COUNT(*) FROM tweets_stream;

SELECT
    t.id AS tweet_id,
    t.text,
    t.created_at,
    u.name AS tv_network
FROM tweets_stream t
INNER JOIN users_stream u
    ON t.author_id = u.id;


---Number of tweets on particular day per TV network---

CREATE OR REPLACE VIEW stream_tweets_per_day_per_network AS
SELECT
    DATE(t.created_at) AS day,
    u.name AS tv_network,
    COUNT(*) AS tweet_count
FROM tweets_stream t
INNER JOIN users_stream u
    ON t.author_id = u.id
GROUP BY
    DATE(t.created_at),
    u.name
ORDER BY
    day,
    tv_network;


SELECT * FROM stream_tweets_per_day_per_network;



---Number of tweets about Ukraine per TV network---

CREATE OR REPLACE VIEW stream_ukraine_tweets_per_network AS
SELECT
    u.name AS tv_network,
    COUNT(*) AS tweet_count
FROM tweets_stream t
INNER JOIN users_stream u
    ON t.author_id = u.id
WHERE LOWER(t.text) LIKE '%ukraine%'
GROUP BY
    u.name
ORDER BY
    tweet_count DESC;


SELECT * FROM stream_ukraine_tweets_per_network;



---Tweets per day---

CREATE OR REPLACE VIEW stream_tweets_per_day AS
SELECT
    DATE(created_at) AS day,
    COUNT(*) AS tweet_count
FROM tweets_stream
GROUP BY
    DATE(created_at)
ORDER BY
    day;

SELECT * FROM stream_tweets_per_day;



---Photo / video / gif count per TV network---

CREATE OR REPLACE VIEW stream_media_count_per_network AS
SELECT
    u.name AS tv_network,
    m.type AS media_type,
    COUNT(*) AS media_count
FROM media_stream m
CROSS JOIN users_stream u
GROUP BY
    u.name,
    m.type
ORDER BY
    u.name,
    m.type;


SELECT * FROM stream_media_count_per_network;





