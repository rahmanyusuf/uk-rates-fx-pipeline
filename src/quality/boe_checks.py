"""Data quality checks for the Bank of England yield curves.

Same shape as fx_checks.py: every check is a query returning the rows that FAIL
(no rows = pass), with table names as placeholders so the tests can run the exact
same SQL against broken copies.
"""

from datetime import date, timedelta

from src.quality.fx_checks import easter_sunday

PROD_TABLES = {
    "raw": "fx.bronze.boe_yc_raw",
    "manifests": "fx.bronze.boe_yc_manifests",
    "silver": "fx.silver.boe_yield_curves",
    "revisions": "fx.silver.boe_yield_curve_revisions",
}

# BoE publication pauses (data dates not published in the daily files; backfilled later)
# "Publication pauses over Christmas. The last pre-pause publication is Friday 18 December,
#  and publication resumes Monday 4 January, with intervening days backfilled."
PUBLICATION_PAUSES = [
    (date(2026, 12, 18), date(2027, 1, 3)),
]

# one-off UK bank holidays that don't follow the usual rules
UK_ONE_OFF_HOLIDAYS = {
    date(1999, 12, 31),  # millennium
    date(2002, 6, 3), date(2002, 6, 4),  # golden jubilee
    date(2011, 4, 29),  # royal wedding
    date(2012, 6, 4), date(2012, 6, 5),  # diamond jubilee
    date(2020, 5, 8),  # VE day (early May moved)
    date(2022, 6, 2), date(2022, 6, 3),  # platinum jubilee (spring moved)
    date(2022, 9, 19),  # state funeral
    date(2023, 5, 8),  # coronation
}
# rule-based holidays that were moved in those years
UK_SKIPPED_RULE_HOLIDAYS = {
    date(2002, 5, 27), date(2012, 5, 28), date(2020, 5, 4), date(2022, 5, 30),
}

# maturities every curve must have every day - gold depends on them
CORE_TENORS = {
    "nominal": [2, 5, 10, 30],
    "real": [5, 10, 30],
    "inflation": [5, 10, 30],
    "ois": [2, 5, 10],
}

# thresholds calibrated on December 2026: normal daily moves reached ~14bp and the
# second difference between neighbouring maturities ~12bp (steep OIS short end),
# so these sit at roughly double "normal"
DAILY_MOVE_BP = 25
KINK_BP = 25
# implied inflation is published as exactly nominal minus real (checked: max diff 0.0)
RECONCILIATION_TOLERANCE_PCT = 0.0001  # 0.01bp


def _first_monday(year, month):
    d = date(year, month, 1)
    return d + timedelta(days=(7 - d.weekday()) % 7)


def _last_monday(year, month):
    d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return d - timedelta(days=d.weekday())


def uk_bank_holidays(year):
    # England & Wales bank holidays (the gilt market follows these)
    easter = easter_sunday(year)
    hols = {
        easter - timedelta(days=2),  # good friday
        easter + timedelta(days=1),  # easter monday
        _first_monday(year, 5),  # early may
        _last_monday(year, 5),  # spring
        _last_monday(year, 8),  # summer
    }
    # new year's day, moved to monday if it falls at the weekend
    ny = date(year, 1, 1)
    hols.add(ny + timedelta(days={5: 2, 6: 1}.get(ny.weekday(), 0)))
    # christmas and boxing day, with weekend substitutes
    xmas, boxing = date(year, 12, 25), date(year, 12, 26)
    if xmas.weekday() == 5:  # saturday: mon 27 + tue 28
        hols |= {date(year, 12, 27), date(year, 12, 28)}
    elif xmas.weekday() == 6:  # sunday: boxing mon 26, christmas tue 27
        hols |= {date(year, 12, 26), date(year, 12, 27)}
    else:
        hols.add(xmas)
        hols.add(boxing if boxing.weekday() < 5 else date(year, 12, 28))
    hols -= UK_SKIPPED_RULE_HOLIDAYS
    hols |= {d for d in UK_ONE_OFF_HOLIDAYS if d.year == year}
    return hols


def in_pause(d):
    return any(start <= d <= end for start, end in PUBLICATION_PAUSES)


def register_uk_calendar(spark, silver_table):
    # temp view of every day the BoE should have published a curve for, between the first
    # and last date in silver: UK business days, minus publication pauses
    bounds = spark.sql(
        f"SELECT MIN(rate_date) AS lo, MAX(rate_date) AS hi FROM {silver_table}"
    ).first()
    hols = set()
    for y in range(bounds.lo.year, bounds.hi.year + 1):
        hols |= uk_bank_holidays(y)
    days = [bounds.lo + timedelta(days=i) for i in range((bounds.hi - bounds.lo).days + 1)]
    business = [d for d in days if d.weekday() < 5 and d not in hols and not in_pause(d)]
    spark.createDataFrame([(d,) for d in business], "cal_date DATE").createOrReplaceTempView(
        "uk_calendar"
    )
    return len(business)


def freshness_min_date(today=None):
    # normally the latest curve should be at most 7 days old (weekend + a holiday + publish lag)
    # during a publication pause, the last curve before the pause is as fresh as it can be,
    # so accept anything from the few days before the pause started
    today = today or date.today()
    min_date = today - timedelta(days=7)
    for start, end in PUBLICATION_PAUSES:
        if start <= today <= end + timedelta(days=7):
            min_date = min(min_date, start - timedelta(days=5))
    return min_date


def _core_tenor_sql():
    return "\n            UNION ALL\n            ".join(
        f"SELECT '{curve}' AS curve, CAST({t} AS DECIMAL(6,3)) AS tenor_years"
        for curve, tenors in CORE_TENORS.items()
        for t in tenors
    )


# (check name, table key, severity, sql returning FAILING rows)
CHECKS = [
    # every file fully loaded: bronze rows per run must match the manifest row_count
    (
        "boe_bronze_reconciliation",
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
    # one row per date, curve and maturity
    (
        "boe_silver_unique_keys",
        "silver",
        "error",
        """
        SELECT rate_date, curve, tenor_years, COUNT(*) AS copies
        FROM {silver}
        GROUP BY rate_date, curve, tenor_years
        HAVING COUNT(*) > 1
        """,
    ),
    # pipeline still running - the latest curve should be recent (pause-aware, see freshness_min_date)
    (
        "boe_silver_freshness",
        "silver",
        "error",
        """
        SELECT MAX(rate_date) AS latest_date, DATE'{freshness_min_date}' AS expected_at_least
        FROM {silver}
        HAVING MAX(rate_date) < DATE'{freshness_min_date}'
        """,
    ),
    # the maturities gold relies on must be there for every curve every day it has data
    (
        "boe_silver_missing_core_tenors",
        "silver",
        "error",
        """
        WITH core AS (
            """
        + _core_tenor_sql()
        + """
        ),
        expected AS (
            SELECT d.rate_date, c.curve, c.tenor_years
            FROM (SELECT DISTINCT rate_date, curve FROM {silver}) d
            JOIN core c ON d.curve = c.curve
        )
        SELECT e.rate_date, e.curve, e.tenor_years
        FROM expected e
        LEFT ANTI JOIN {silver} s
            ON s.rate_date = e.rate_date AND s.curve = e.curve AND s.tenor_years = e.tenor_years
        """,
    ),
    # every curve should have every UK business day between its first and last date
    # warning until the calendar has been checked against a full year of archive data;
    # the daily "latest" file may also miss month-end days, which only the archive fills
    (
        "boe_silver_missing_business_days",
        "silver",
        "warning",
        """
        WITH active AS (
            SELECT curve, MIN(rate_date) AS first_date, MAX(rate_date) AS last_date
            FROM {silver}
            GROUP BY curve
        ),
        expected AS (
            SELECT c.cal_date AS rate_date, a.curve
            FROM uk_calendar c
            JOIN active a ON c.cal_date BETWEEN a.first_date AND a.last_date
        )
        SELECT e.rate_date, e.curve
        FROM expected e
        LEFT ANTI JOIN (SELECT DISTINCT rate_date, curve FROM {silver}) s
            ON s.rate_date = e.rate_date AND s.curve = e.curve
        """,
    ),
    # the BoE publishes implied inflation as exactly nominal minus real - if that stops
    # holding, one of the three curves is wrong or misaligned
    (
        "boe_silver_inflation_reconciles",
        "silver",
        "error",
        """
        SELECT i.rate_date, i.tenor_years,
               n.rate_pct - r.rate_pct AS nominal_minus_real,
               i.rate_pct AS inflation
        FROM {silver} i
        JOIN {silver} n ON n.curve = 'nominal' AND n.rate_date = i.rate_date AND n.tenor_years = i.tenor_years
        JOIN {silver} r ON r.curve = 'real' AND r.rate_date = i.rate_date AND r.tenor_years = i.tenor_years
        WHERE i.curve = 'inflation'
          AND ABS((n.rate_pct - r.rate_pct) - i.rate_pct) > {reconciliation_tolerance}
        """,
    ),
    # a move of more than DAILY_MOVE_BP basis points in a day at one maturity
    # warning - big days are real (e.g. the 2022 gilt crisis); a bad print shows up here too
    (
        "boe_silver_daily_move_outliers",
        "silver",
        "warning",
        """
        WITH c AS (
            SELECT curve, tenor_years, rate_date, rate_pct,
                   (rate_pct - LAG(rate_pct) OVER (PARTITION BY curve, tenor_years ORDER BY rate_date)) * 100 AS change_bp
            FROM {silver}
        )
        SELECT curve, tenor_years, rate_date, ROUND(change_bp, 2) AS change_bp
        FROM c
        WHERE ABS(change_bp) > {daily_move_bp}
        """,
    ),
    # fitted curves are smooth - a sharp kink at one maturity (second difference between
    # neighbouring half-year points) usually means one bad value
    (
        "boe_silver_curve_kinks",
        "silver",
        "warning",
        """
        WITH k AS (
            SELECT curve, rate_date, tenor_years,
                   -- window calls in brackets: Spark reads `OVER w - x` as an identifier named w-x
                   ((LAG(rate_pct) OVER w) - 2 * rate_pct + (LEAD(rate_pct) OVER w)) * 100 AS second_diff_bp,
                   tenor_years - (LAG(tenor_years) OVER w) AS gap_before,
                   (LEAD(tenor_years) OVER w) - tenor_years AS gap_after
            FROM {silver}
            WINDOW w AS (PARTITION BY curve, rate_date ORDER BY tenor_years)
        )
        SELECT curve, rate_date, tenor_years, ROUND(second_diff_bp, 2) AS second_diff_bp
        FROM k
        WHERE gap_before = 0.5 AND gap_after = 0.5
          AND ABS(second_diff_bp) > {kink_bp}
        """,
    ),
    # history the BoE revised since we first loaded it - logged by the silver notebook
    # warning, for information: revisions are expected (monthly archive updates, source changes)
    (
        "boe_silver_recent_revisions",
        "revisions",
        "warning",
        """
        SELECT curve, rate_date, tenor_years, old_rate_pct, new_rate_pct, change_bp, detected_at
        FROM {revisions}
        WHERE detected_at >= current_timestamp() - INTERVAL 1 DAY
        """,
    ),
]


def check_params(today=None):
    return {
        "freshness_min_date": freshness_min_date(today).isoformat(),
        "reconciliation_tolerance": RECONCILIATION_TOLERANCE_PCT,
        "daily_move_bp": DAILY_MOVE_BP,
        "kink_bp": KINK_BP,
    }


def run_checks(spark, tables, only=None, today=None):
    # register_uk_calendar must be called first so uk_calendar exists
    params = check_params(today)
    results = []
    for name, table_key, severity, sql in CHECKS:
        if only and name not in only:
            continue
        failing = spark.sql(sql.format(**tables, **params))
        n = failing.count()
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
