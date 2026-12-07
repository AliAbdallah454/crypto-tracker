"""Convert the downloaded Elon Musk posts dataset (CSV) into clean, typed Parquet files.

    uv run python -m crypto_tracker.backfill.elon_posts
    uv run python -m crypto_tracker.backfill.elon_posts --csv-dir csv-data/another_dataset
    uv run python -m crypto_tracker.backfill.elon_posts --csv-dir s3://<bucket>/raw/elon_posts

The CSVs stay where they are as the untouched raw copy; re-running rebuilds the Parquet from
them. The lake is `data/` locally, or S3 when $LAKE_ROOT says so (see crypto_tracker.storage). Column names are generic (source, author, created_at, text, ...) so posts streamed
later, from X or other sites, can be written with the same schema.

Layout, hive-partitioned so DuckDB turns the folder names into columns:
    data/elon_posts/source=x/year=2021/posts_<uuid>.parquet
"""

import argparse

from crypto_tracker import storage

DEFAULT_CSV_DIR = "csv-data/elon_must_tweets_2010_2025_april"
DEFAULT_DIR = storage.lake_path("elon_posts")
AUTHOR = "elonmusk"

# Ids are 19-digit numbers. Auto-detection reads the sparse id columns as DOUBLE, which
# silently rounds them, so everything is read as text and cast explicitly. A few hundred ids
# are already rounded in the CSV itself (written as e.g. 9.232382645338112e+17); those can't
# be recovered and become NULL rather than pointing at the wrong post.
EXACT_ID = "CASE WHEN regexp_full_match({c}, '[0-9]+') THEN CAST({c} AS BIGINT) END"

SELECT_POSTS = f"""
    SELECT
        CAST(p.id AS BIGINT) AS id,
        'x' AS source,
        '{{author}}' AS author,
        CAST(p.createdAt AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS created_at,  -- UTC, like candle ts
        year(CAST(p.createdAt AS TIMESTAMPTZ) AT TIME ZONE 'UTC') AS year,
        p.fullText AS text,
        p.url,
        TRY_CAST(p.isReply AS BOOLEAN) AS is_reply,
        TRY_CAST(p.isRetweet AS BOOLEAN) AS is_retweet,
        TRY_CAST(p.isQuote AS BOOLEAN) AS is_quote,
        {EXACT_ID.format(c="p.inReplyToId")} AS in_reply_to_id,
        p.inReplyToUsername AS in_reply_to_author,
        {EXACT_ID.format(c="p.conversationId")} AS conversation_id,
        COALESCE({EXACT_ID.format(c="p.quoteId")}, CAST(q.orig_tweet_id AS BIGINT)) AS quoted_id,
        q.orig_tweet_username AS quoted_author,
        q.orig_tweet_text AS quoted_text,
        TRY_CAST(p.likeCount AS BIGINT) AS likes,
        TRY_CAST(p.retweetCount AS BIGINT) AS reposts,
        TRY_CAST(p.replyCount AS BIGINT) AS replies,
        TRY_CAST(p.quoteCount AS BIGINT) AS quotes,
        TRY_CAST(p.viewCount AS BIGINT) AS views,
        TRY_CAST(p.bookmarkCount AS BIGINT) AS bookmarks,
        NULL::TIMESTAMP AS fetched_at  -- unknown for this dataset; set by the live stream
    FROM read_csv('{{posts_csv}}', all_varchar = true) p
    LEFT JOIN (
        SELECT * FROM read_csv('{{quotes_csv}}', all_varchar = true)
        QUALIFY row_number() OVER (PARTITION BY musk_tweet_id) = 1
    ) q ON q.musk_tweet_id = p.id
    WHERE TRY_CAST(p.id AS BIGINT) IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY p.id) = 1  -- drop duplicate rows, if any
    ORDER BY created_at
"""


def convert(csv_dir: str, dest: str) -> None:
    s3 = storage.is_s3(csv_dir) or storage.is_s3(dest)
    with storage.connect(s3=s3) as con:
        old = storage.glob(con, f"{dest}/**/*.parquet")
        sql = SELECT_POSTS.format(author=AUTHOR, posts_csv=f"{csv_dir}/all_musk_posts.csv",
                                  quotes_csv=f"{csv_dir}/musk_quote_tweets.csv")
        con.execute(f"""
            COPY ({sql}) TO '{dest}' (FORMAT parquet, PARTITION_BY (source, year), COMPRESSION zstd,
                                      FILENAME_PATTERN 'posts_{{uuid}}', OVERWRITE_OR_IGNORE)
        """)
    # Only now drop the previous files. In between readers see both copies, which is harmless:
    # the elon_posts view keeps one row per post.
    storage.delete(old)


def summarize(dest: str) -> None:
    with storage.connect(s3=storage.is_s3(dest)) as con:
        con.sql(f"""
            SELECT source, author, count(*) AS posts, min(created_at) AS first, max(created_at) AS last,
                   count(*) FILTER (WHERE is_reply) AS replies, count(*) FILTER (WHERE quoted_text IS NOT NULL) AS with_quoted_text
            FROM read_parquet('{dest}/**/*.parquet', hive_partitioning = true)
            GROUP BY ALL
        """).show()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--csv-dir", default=DEFAULT_CSV_DIR, help="folder with the CSVs, local or s3://")
    parser.add_argument("--data-dir", default=DEFAULT_DIR)
    args = parser.parse_args()

    convert(args.csv_dir, args.data_dir)
    print(f"Wrote {args.data_dir}/")
    summarize(args.data_dir)


if __name__ == "__main__":
    main()
