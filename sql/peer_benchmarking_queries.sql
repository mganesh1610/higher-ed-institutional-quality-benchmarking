-- Complex Multi-Table Benchmarking, Peer-Gap, Financial Aid & Bibliometric Queries
-- Designed for Relational SQLite/PostgreSQL Execution and Tableau / Alteryx Consumption

-- 1. Carnegie Peer-Tier Summary with Student Success, Financial Aid & Citation Impact
WITH base_metrics AS (
    SELECT
        d.unitid,
        d.carnegie_tier,
        d.sector_label,
        d.enrollment_size,
        s.retention_rate_ft,
        s.grad_rate_6yr,
        s.pell_grant_rate,
        s.avg_net_price,
        s.instructional_exp_per_fte,
        s.median_earnings_10yr,
        b.works_count,
        b.cited_by_count,
        b.two_yr_mean_citedness,
        b.h_index,
        b.citations_per_student
    FROM dim_institution d
    INNER JOIN fact_student_success_aid s ON d.unitid = s.unitid
    LEFT JOIN fact_bibliometrics b ON d.unitid = b.unitid
    WHERE s.grad_rate_6yr IS NOT NULL
      AND s.retention_rate_ft IS NOT NULL
),
ranked_peers AS (
    SELECT
        *,
        PERCENT_RANK() OVER (PARTITION BY carnegie_tier ORDER BY grad_rate_6yr) AS grad_pct_rank,
        PERCENT_RANK() OVER (PARTITION BY carnegie_tier ORDER BY retention_rate_ft) AS ret_pct_rank,
        AVG(grad_rate_6yr) OVER (PARTITION BY carnegie_tier) AS tier_mean_grad,
        AVG(retention_rate_ft) OVER (PARTITION BY carnegie_tier) AS tier_mean_ret,
        AVG(avg_net_price) OVER (PARTITION BY carnegie_tier) AS tier_mean_net_price
    FROM base_metrics
)
SELECT
    carnegie_tier,
    COUNT(*) AS institution_count,
    SUM(enrollment_size) AS total_enrollment,
    ROUND(AVG(retention_rate_ft) * 100.0, 2) AS avg_retention_pct,
    ROUND(AVG(grad_rate_6yr) * 100.0, 2) AS avg_grad_6yr_pct,
    ROUND(AVG(pell_grant_rate) * 100.0, 2) AS avg_pell_pct,
    ROUND(AVG(avg_net_price), 0) AS avg_net_price_usd,
    ROUND(AVG(instructional_exp_per_fte), 0) AS avg_inst_exp_per_fte_usd,
    ROUND(AVG(median_earnings_10yr), 0) AS avg_earnings_10yr_usd,
    COUNT(cited_by_count) AS bibliometric_linked_count,
    ROUND(AVG(two_yr_mean_citedness), 2) AS avg_2yr_citedness,
    ROUND(AVG(h_index), 1) AS avg_h_index
FROM ranked_peers
GROUP BY carnegie_tier
ORDER BY avg_grad_6yr_pct DESC;

-- 2. Peer-Tier Gap-to-Top-Quartile & Value-Efficiency Matrix (Institution Level)
WITH tier_q75 AS (
    SELECT
        carnegie_tier,
        MIN(grad_rate_6yr) AS p75_grad_rate
    FROM (
        SELECT
            d.carnegie_tier,
            s.grad_rate_6yr,
            PERCENT_RANK() OVER (PARTITION BY d.carnegie_tier ORDER BY s.grad_rate_6yr) AS pr
        FROM dim_institution d
        INNER JOIN fact_student_success_aid s ON d.unitid = s.unitid
        WHERE s.grad_rate_6yr IS NOT NULL
    )
    WHERE pr >= 0.75
    GROUP BY carnegie_tier
)
SELECT
    d.unitid,
    d.carnegie_tier,
    d.sector_label,
    d.state_code,
    d.enrollment_size,
    ROUND(s.retention_rate_ft * 100.0, 2) AS retention_pct,
    ROUND(s.grad_rate_6yr * 100.0, 2) AS grad_6yr_pct,
    ROUND(q.p75_grad_rate * 100.0, 2) AS peer_p75_grad_pct,
    ROUND((q.p75_grad_rate - s.grad_rate_6yr) * 100.0, 2) AS gap_to_top_quartile_pp,
    ROUND(s.pell_grant_rate * 100.0, 2) AS pell_pct,
    ROUND(s.avg_net_price, 0) AS avg_net_price_usd,
    ROUND(CASE WHEN s.avg_net_price > 0 THEN (s.grad_rate_6yr * 100.0) / (s.avg_net_price / 10000.0) END, 2) AS grad_pts_per_10k_net_price,
    COALESCE(b.cited_by_count, 0) AS total_citations,
    ROUND(COALESCE(b.two_yr_mean_citedness, 0.0), 2) AS two_yr_citedness
FROM dim_institution d
INNER JOIN fact_student_success_aid s ON d.unitid = s.unitid
INNER JOIN tier_q75 q ON d.carnegie_tier = q.carnegie_tier
LEFT JOIN fact_bibliometrics b ON d.unitid = b.unitid
WHERE s.grad_rate_6yr IS NOT NULL
ORDER BY d.carnegie_tier, gap_to_top_quartile_pp ASC;

-- 3. Multi-Year Bibliometric Citation Velocity (Recent 5-Year vs. Prior 5-Year Window)
WITH period_cites AS (
    SELECT
        d.carnegie_tier,
        SUM(CASE WHEN y.pub_year BETWEEN 2016 AND 2020 THEN y.cited_by_count ELSE 0 END) AS cites_2016_2020,
        SUM(CASE WHEN y.pub_year BETWEEN 2021 AND 2025 THEN y.cited_by_count ELSE 0 END) AS cites_2021_2025,
        SUM(CASE WHEN y.pub_year BETWEEN 2016 AND 2020 THEN y.works_count ELSE 0 END) AS works_2016_2020,
        SUM(CASE WHEN y.pub_year BETWEEN 2021 AND 2025 THEN y.works_count ELSE 0 END) AS works_2021_2025,
        COUNT(DISTINCT y.unitid) AS institutions_tracked
    FROM fact_citation_yearly y
    INNER JOIN dim_institution d ON y.unitid = d.unitid
    GROUP BY d.carnegie_tier
)
SELECT
    carnegie_tier,
    institutions_tracked,
    works_2016_2020,
    works_2021_2025,
    cites_2016_2020,
    cites_2021_2025,
    ROUND(((cites_2021_2025 - cites_2016_2020) * 100.0) / NULLIF(cites_2016_2020, 0), 2) AS citation_growth_pct
FROM period_cites
ORDER BY cites_2021_2025 DESC;
