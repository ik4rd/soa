import json
from datetime import timedelta

from app.common import clickhouse, utcnow


DAILY_QUERY = """
SELECT
    count() AS processed,
    uniqExact(user_id) AS dau,
    ifNull(avgOrNullIf(progress_seconds, event_type = 'VIEW_FINISHED'), 0) AS average_watch_seconds,
    countIf(event_type = 'VIEW_STARTED') AS started,
    countIf(event_type = 'VIEW_FINISHED') AS finished
FROM cinema.events FINAL
WHERE toDate(timestamp) = {date:Date}
FORMAT JSONEachRow
"""

TOP_QUERY = """
SELECT movie_id, count() AS views,
    row_number() OVER (ORDER BY views DESC, movie_id) AS rank
FROM cinema.events FINAL
WHERE toDate(timestamp) = {date:Date} AND event_type = 'VIEW_STARTED'
GROUP BY movie_id
ORDER BY rank
FORMAT JSONEachRow
"""

RETENTION_QUERY = """
WITH cohorts AS
(
    SELECT user_id, min(toDate(timestamp)) AS cohort
    FROM cinema.events FINAL
    WHERE event_type = 'VIEW_STARTED'
    GROUP BY user_id
), activity AS
(
    SELECT DISTINCT user_id, toDate(timestamp) AS active_date
    FROM cinema.events FINAL
    WHERE event_type = 'VIEW_STARTED'
)
SELECT dateDiff('day', cohort, active_date) AS day,
    uniqExact(activity.user_id) AS returned
FROM cohorts INNER JOIN activity ON cohorts.user_id = activity.user_id
WHERE cohort = {date:Date} AND active_date BETWEEN cohort AND addDays(cohort, 7)
GROUP BY day
ORDER BY day
FORMAT JSONEachRow
"""


def rows(query, day):
    return [json.loads(line) for line in clickhouse(query, {"date": day.isoformat()}).splitlines()]


def calculate(day):
    computed_at = utcnow()
    daily = rows(DAILY_QUERY, day)[0]
    result = []

    def add(metric, value, dimension=""):
        result.append({
            "date": day.isoformat(), "metric": metric, "dimension": dimension,
            "value": value, "computed_at": computed_at.strftime("%Y-%m-%d %H:%M:%S.%f"),
        })

    add("dau", daily["dau"])
    add("average_watch_seconds", daily["average_watch_seconds"])
    started, finished = int(daily["started"]), int(daily["finished"])
    add("views_started", started)
    add("views_finished", finished)
    add("conversion", finished / started if started else 0)
    for movie in rows(TOP_QUERY, day):
        add("movie_views", movie["views"], movie["movie_id"])
        add("movie_rank", movie["rank"], movie["movie_id"])
    retention = {int(row["day"]): int(row["returned"]) for row in rows(RETENTION_QUERY, day)}
    cohort_size = retention.get(0, 0)
    add("cohort_size", cohort_size)
    for age in range(8):
        mature = day + timedelta(days=age) < computed_at.date()
        value = retention.get(age, 0) / cohort_size if mature and cohort_size else None
        add(f"retention_d{age}", value)
    return int(daily["processed"]), result
