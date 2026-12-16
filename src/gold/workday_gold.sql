-- Workday gold layer (SQL SDP). Reads the hcm_* tables landed by Lakeflow Connect
-- in the same catalog.schema and builds analytics-ready materialized views.
-- All logic is deterministic (no current_date()) so MVs can refresh incrementally;
-- compute "as-of" metrics such as tenure at query time.

-- One row per position-to-org mapping, pivoted to the org types analysts use.
CREATE OR REFRESH MATERIALIZED VIEW gold_position_orgs
COMMENT 'Primary org assignments per worker position (supervisory, cost center, company, region)'
AS SELECT
  worker_id,
  position_id,
  max(CASE WHEN organization_type_code = 'SUPERVISORY' THEN organization_id END)   AS supervisory_org_id,
  max(CASE WHEN organization_type_code = 'SUPERVISORY' THEN organization_name END) AS supervisory_org,
  max(CASE WHEN organization_type_code = 'COST_CENTER' THEN organization_name END) AS cost_center,
  max(CASE WHEN organization_type_code = 'COMPANY'     THEN organization_name END) AS company,
  max(CASE WHEN organization_type_code = 'REGION'      THEN organization_name END) AS region
FROM hcm_worker_position_organization
GROUP BY worker_id, position_id;

-- Worker dimension: worker + primary position + orgs + manager.
CREATE OR REFRESH MATERIALIZED VIEW gold_dim_worker (
  CONSTRAINT worker_id_not_null EXPECT (worker_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'One row per Workday worker with primary position, org assignments, and manager'
AS SELECT
  w.id                               AS worker_id,
  w.user_name,
  w.active,
  w.terminated,
  w.hire_date,
  w.original_hire_date,
  w.rehire,
  w.termination_date,
  w.primary_termination_category,
  w.primary_termination_reason,
  w.termination_involuntary,
  w.regrettable_termination,
  w.home_country,
  p.position_id,
  p.business_title,
  p.job_profile_id,
  p.job_profile_name,
  p.management_level_descriptor      AS management_level,
  p.worker_type_descriptor           AS worker_type,
  p.position_time_type,
  p.full_time_equivalent_percentage  AS fte_pct,
  p.scheduled_weekly_hours,
  p.business_site_name               AS work_location,
  p.pay_rate_type,
  o.supervisory_org_id,
  o.supervisory_org,
  o.cost_center,
  o.company,
  o.region,
  element_at(m.manager_id, 1)        AS manager_worker_id
FROM hcm_workers w
LEFT JOIN hcm_worker_positions p
  ON p.worker_id = w.id AND p.is_primary_job
LEFT JOIN gold_position_orgs o
  ON o.worker_id = p.worker_id AND o.position_id = p.position_id
LEFT JOIN hcm_worker_position_manager m
  ON m.worker_id = p.worker_id AND m.position_id = p.position_id;

-- Active headcount and FTE by org slice.
CREATE OR REFRESH MATERIALIZED VIEW gold_headcount_by_org
COMMENT 'Active headcount and FTE by region, supervisory org, worker type, and management level'
AS SELECT
  region,
  supervisory_org,
  company,
  worker_type,
  management_level,
  count(*)                     AS headcount,
  sum(coalesce(fte_pct, 0)) / 100 AS fte
FROM gold_dim_worker
WHERE active
GROUP BY ALL;

-- Hires and terminations by year and region (attrition trend).
CREATE OR REFRESH MATERIALIZED VIEW gold_hires_terms_by_year
COMMENT 'Hires and terminations (voluntary vs involuntary, regrettable) by year and region'
AS
WITH events AS (
  SELECT year(hire_date) AS year, region, 1 AS hires, 0 AS terms,
         0 AS voluntary_terms, 0 AS involuntary_terms, 0 AS regrettable_terms
  FROM gold_dim_worker WHERE hire_date IS NOT NULL
  UNION ALL
  SELECT year(termination_date), region, 0, 1,
         CASE WHEN termination_involuntary THEN 0 ELSE 1 END,
         CASE WHEN termination_involuntary THEN 1 ELSE 0 END,
         CASE WHEN regrettable_termination THEN 1 ELSE 0 END
  FROM gold_dim_worker WHERE terminated AND termination_date IS NOT NULL
)
SELECT year, region,
       sum(hires) AS hires, sum(terms) AS terminations,
       sum(voluntary_terms) AS voluntary_terminations,
       sum(involuntary_terms) AS involuntary_terminations,
       sum(regrettable_terms) AS regrettable_terminations
FROM events
GROUP BY year, region;

-- Manager span of control.
CREATE OR REFRESH MATERIALIZED VIEW gold_manager_span
COMMENT 'Direct reports per manager (active workers only)'
AS SELECT
  e.manager_worker_id,
  mgr.business_title  AS manager_title,
  mgr.supervisory_org AS manager_org,
  mgr.region          AS manager_region,
  count(*)            AS direct_reports
FROM gold_dim_worker e
LEFT JOIN gold_dim_worker mgr ON mgr.worker_id = e.manager_worker_id
WHERE e.active AND e.manager_worker_id IS NOT NULL
GROUP BY ALL;

-- ---------------------------------------------------------------------------
-- Workday Reports (RaaS) gold. The custom reports carry fields the HCM API
-- doesn't (performance rating, high-potential, compa-ratio, names). The demo
-- reports have no Worker WID, so HCM and RaaS join at the supervisory-org level;
-- add the Worker WID to the custom report to join at worker level.
-- ---------------------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW gold_talent_by_org
COMMENT 'Performance and pay positioning by supervisory org, from the All_Active_Employees_Data report'
AS SELECT
  Supervisory_Organization_Name                     AS supervisory_org,
  Region                                            AS region,
  count(*)                                          AS employees,
  -- Rating_Numeric is 0 (with null Rating_String) for unrated employees; scale is 1-5.
  count_if(Rating_Numeric > 0)                      AS rated_employees,
  round(avg(nullif(Rating_Numeric, 0)), 2)          AS avg_rating,
  count_if(Rating_Numeric >= 4)                     AS exceeds_count,
  count_if(Rating_Numeric BETWEEN 1 AND 2)          AS below_count,
  count_if(is_high_potential)                       AS high_potential_count,
  round(avg(`Compa-Ratio`), 3)                      AS avg_compa_ratio,
  count_if(`Compa-Ratio` < 0.9)                     AS below_band_count
FROM raas_active_employees
GROUP BY ALL;

-- HCM workforce metrics + RaaS talent metrics in one org scorecard.
CREATE OR REFRESH MATERIALIZED VIEW gold_org_scorecard
COMMENT 'Supervisory-org scorecard: HCM headcount/attrition joined to RaaS talent metrics'
AS
WITH hcm AS (
  SELECT
    supervisory_org,
    count_if(active)                                   AS active_headcount,
    round(sum(CASE WHEN active THEN coalesce(fte_pct, 0) END) / 100, 1) AS active_fte,
    count_if(terminated)                               AS terminations,
    count_if(terminated AND NOT termination_involuntary) AS voluntary_terminations,
    count_if(regrettable_termination)                  AS regrettable_terminations
  FROM gold_dim_worker
  WHERE supervisory_org IS NOT NULL
  GROUP BY supervisory_org
),
talent AS (
  SELECT
    supervisory_org,
    sum(employees)                                     AS report_employees,
    sum(rated_employees)                               AS rated_employees,
    round(sum(avg_rating * rated_employees) / nullif(sum(rated_employees), 0), 2) AS avg_rating,
    sum(high_potential_count)                          AS high_potential_count,
    round(sum(avg_compa_ratio * employees) / sum(employees), 3) AS avg_compa_ratio,
    sum(below_band_count)                              AS below_band_count
  FROM gold_talent_by_org
  GROUP BY supervisory_org
)
SELECT
  h.*,
  round(h.terminations / nullif(h.active_headcount + h.terminations, 0), 3) AS attrition_rate,
  t.report_employees,
  t.rated_employees,
  t.avg_rating,
  t.high_potential_count,
  t.avg_compa_ratio,
  t.below_band_count
FROM hcm h
LEFT JOIN talent t USING (supervisory_org);

-- Flatten the nested time-off plan array from the Time_Off_Balances_by_Country report.
CREATE OR REFRESH MATERIALIZED VIEW gold_time_off_balances
COMMENT 'One row per worker and time-off plan (exploded from the RaaS nested array)'
AS SELECT
  r.Worker               AS worker,
  r.location,
  p.Time_Off_Plan        AS time_off_plan,
  p.unitOfTime           AS unit_of_time,
  p.Balance              AS balance,
  p.Time_Taken_YTD       AS time_taken_ytd
FROM raas_time_off_balances_by_country r
LATERAL VIEW explode(r.All_Eligible_Time_Off_Plans_for_Worker_group) t AS p;
