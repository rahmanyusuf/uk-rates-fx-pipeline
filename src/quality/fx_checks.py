from datetime import date, timedelta

# real tables - tests swap these for copies in fx.dq_test
PROD_TABLES = {
    "raw": "fx.bronze.ecb_exr_raw",
    "manifests": "fx.bronze.ecb_exr_manifests",
    "silver": "fx.silver.fx_rates",
    "gold_rates": "fx.gold.gbp_rates",
    "gold_returns": "fx.gold.gbp_returns",
}


# currencies whose rate is fixed by design - a repeated rate is expected, not a stale feed
# keep the reason next to each one so it's clear why it's excluded
PEGGED_CURRENCIES = {
    "BGN": "pegged to EUR at 1.95583 until euro adoption on 1 Jan 2026",
}
PEGGED_SQL_LIST = ", ".join(f"'{c}'" for c in PEGGED_CURRENCIES)

# how many working days in a row the same rate counts as stale
STALE_DAYS_DEFAULT = 3

# currencies quoted so coarsely that a repeated rate is normal - they get a longer threshold
# (not excluded like pegs: they float, so a genuinely frozen feed should still be caught)
COARSE_QUOTED_CURRENCIES = {
    "ISK": (10, "quoted to 1 decimal place (~0.15% steps at ~136/EUR), often unchanged for several days"),
}
STALE_THRESHOLD_SQL = (
    "CASE currency "
    + " ".join(f"WHEN '{c}' THEN {days}" for c, (days, _) in COARSE_QUOTED_CURRENCIES.items())
    + f" ELSE {STALE_DAYS_DEFAULT} END"
)


def easter_sunday(year):
    # anonymous gregorian algorithm - works out easter for any year
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def target_holidays(year):
    # TARGET closing days - the ECB doesn't publish reference rates on these
    easter = easter_sunday(year)
    return {
        date(year, 1, 1),
        easter - timedelta(days=2),  # good friday
        easter + timedelta(days=1),  # easter monday
        date(year, 5, 1),
        date(year, 12, 25),
        date(year, 12, 26),
    }


def register_target_calendar(spark, silver_table):
    # temp view of every ECB publishing day between the first and last date in silver
    # used by the gap and unexpected date checks
    bounds = spark.sql(
        f"SELECT MIN(rate_date) AS lo, MAX(rate_date) AS hi FROM {silver_table}"
    ).first()
    holidays = set()
    for y in range(bounds.lo.year, bounds.hi.year + 1):
        holidays |= target_holidays(y)
    all_days = [
        bounds.lo + timedelta(days=i) for i in range((bounds.hi - bounds.lo).days + 1)
    ]
    working_days = [d for d in all_days if d.weekday() < 5 and d not in holidays]
    spark.createDataFrame(
        [(d,) for d in working_days], "cal_date DATE"
    ).createOrReplaceTempView("target_calendar")
    return len(working_days)


# each check is a query that returns the rows that FAIL - no rows back means it passed
# (check name, which table it's about, severity, sql)
# error = data is wrong, stop the job. warning = worth looking at, might be legit
CHECKS = [
    # every file fully loaded into bronze
    # compares rows loaded per run against the row_count the fetch script wrote in the manifest
    # a mismatch means a file was only partly loaded or got loaded twice
    (
        "bronze_reconciliation",
        "manifests",
        "error",
        """
        SELECT m._run_id, m.row_count AS expected, COUNT(r._run_id) AS loaded
        FROM {manifests} m
        LEFT JOIN {raw} r ON m._run_id = r._run_id
        GROUP BY m._run_id, m.row_count
        HAVING m.row_count <> COUNT(r._run_id)
        """,
    ),
    # silver should have exactly one row per currency per day
    # anything with more than one copy means the dedupe or merge has broken
    (
        "silver_unique_keys",
        "silver",
        "error",
        """
        SELECT rate_date, currency, COUNT(*) AS copies
        FROM {silver}
        GROUP BY rate_date, currency
        HAVING COUNT(*) > 1
        """,
    ),
    # an exchange rate can never be zero or negative - if it is the value is corrupt
    (
        "silver_positive_rates",
        "silver",
        "error",
        """
        SELECT rate_date, currency, rate_per_eur
        FROM {silver}
        WHERE rate_per_eur <= 0
        """,
    ),
    # is the pipeline still running?
    # latest date in silver more than 5 days old means nothing new has landed
    # 5 days so a weekend plus a holiday doesn't set it off
    (
        "silver_freshness",
        "silver",
        "error",
        """
        SELECT MAX(rate_date) AS latest_date
        FROM {silver}
        HAVING MAX(rate_date) < date_sub(current_date(), 5)
        """,
    ),
    # every currency should have a rate on every TARGET working day while it's active
    # active = between its first and last date, so a discontinued currency (BGN) doesn't show as missing forever
    # builds the full list of expected (date, currency) pairs then returns the ones silver doesn't have
    (
        "silver_missing_working_days",
        "silver",
        "error",
        """
        WITH active AS (
            SELECT currency, MIN(rate_date) AS first_date, MAX(rate_date) AS last_date
            FROM {silver}
            GROUP BY currency
        ),
        expected AS (
            SELECT c.cal_date AS rate_date, a.currency
            FROM target_calendar c
            JOIN active a ON c.cal_date BETWEEN a.first_date AND a.last_date
        )
        SELECT e.rate_date, e.currency
        FROM expected e
        LEFT ANTI JOIN {silver} s ON s.rate_date = e.rate_date AND s.currency = e.currency
        """,
    ),
    # data on a weekend or TARGET holiday - the ECB doesn't publish then
    # either bad data or the holiday calendar is wrong, both worth knowing
    (
        "silver_unexpected_dates",
        "silver",
        "warning",
        """
        SELECT DISTINCT s.rate_date
        FROM {silver} s
        LEFT ANTI JOIN target_calendar c ON s.rate_date = c.cal_date
        """,
    ),
    # currencies that stopped being published before the latest date
    # flagged once per currency rather than as a gap every day after it stopped
    # warning not error because it can be legit (BGN stopped when bulgaria joined the euro)
    (
        "silver_discontinued_currencies",
        "silver",
        "warning",
        """
        SELECT currency, MAX(rate_date) AS last_date
        FROM {silver}
        GROUP BY currency
        HAVING MAX(rate_date) < (SELECT MAX(rate_date) FROM {silver})
        """,
    ),
    # same rate N working days in a row - usually means a feed has stopped updating
    # N = 3 by default, longer for coarsely quoted currencies (COARSE_QUOTED_CURRENCIES)
    # pegged currencies (PEGGED_CURRENCIES) are excluded - their rate is meant to stay the same
    # gaps and islands: the difference of two row numbers is constant within a run of identical rates,
    # so it groups each run; run_pos is the row's position in its run, flagged once it reaches N
    (
        "silver_stale_rates",
        "silver",
        "warning",
        """
        WITH numbered AS (
            SELECT currency, rate_date, rate_per_eur,
                   ROW_NUMBER() OVER (PARTITION BY currency ORDER BY rate_date)
                 - ROW_NUMBER() OVER (PARTITION BY currency, rate_per_eur ORDER BY rate_date) AS run_group
            FROM {silver}
            WHERE currency NOT IN ("""
        + PEGGED_SQL_LIST
        + """)
        ),
        runs AS (
            SELECT currency, rate_date, rate_per_eur,
                   ROW_NUMBER() OVER (PARTITION BY currency, rate_per_eur, run_group ORDER BY rate_date) AS run_pos,
                   """
        + STALE_THRESHOLD_SQL
        + """ AS threshold
            FROM numbered
        )
        SELECT currency, rate_date, rate_per_eur, run_pos AS days_unchanged
        FROM runs
        WHERE run_pos >= threshold
        """,
    ),
    # same as silver - one row per currency per day in the gbp cross rates
    # a duplicate here would mean the self join matched more than one gbp row
    (
        "gold_unique_keys",
        "gold_rates",
        "error",
        """
        SELECT rate_date, currency, COUNT(*) AS copies
        FROM {gold_rates}
        GROUP BY rate_date, currency
        HAVING COUNT(*) > 1
        """,
    ),
    # a daily move bigger than 5x the normal daily vol for that currency
    # uses yesterday's 20 day vol so a huge move today can't inflate the vol it's compared against
    # warning not error - big moves can be real market events, not just bad data
    (
        "gold_return_outliers",
        "gold_returns",
        "warning",
        """
        WITH r AS (
            SELECT currency, rate_date, log_return,
                   LAG(vol_20d) OVER (PARTITION BY currency ORDER BY rate_date) AS prev_vol
            FROM {gold_returns}
        )
        SELECT currency, rate_date,
               ROUND(log_return, 5) AS log_return,
               ROUND(prev_vol, 5) AS prev_vol,
               ROUND(ABS(log_return) / prev_vol, 1) AS sigmas
        FROM r
        WHERE prev_vol IS NOT NULL AND ABS(log_return) > 5 * prev_vol
        """,
    ),
]


def run_checks(spark, tables, only=None):
    # runs every check (or just the ones named in `only`) against the given tables
    # register_target_calendar must be called first so target_calendar exists
    results = []
    for name, table_key, severity, sql in CHECKS:
        if only and name not in only:
            continue
        failing = spark.sql(sql.format(**tables))
        n = failing.count()
        # keep a few example rows so there's something to look at when it fails
        sample = "; ".join(str(r.asDict()) for r in failing.limit(5).collect())
        results.append(
            {
                "check_name": name,
                "table_name": tables[table_key],
                "severity": severity,
                "passed": n == 0,
                "failed_count": n,
                "details": sample,
            }
        )
    return results
