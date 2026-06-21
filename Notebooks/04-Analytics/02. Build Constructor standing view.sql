-- Databricks notebook source
-- DBTITLE 1,Cell 2
CREATE OR REPLACE VIEW f1_catalog.gold.V_Constructor_standings
AS
with constructor_session_summary
as
(select r.season,
        d.constructor_id,
        d.constructor_name,
        d.nationality,
        count(*) as race_start,
        sum(r.points) as total_points,
        count_if(r.is_win) as number_of_wins,
        count_if(r.is_podium) as number_of_podiums
         from F1_catalog.gold.fact_session_result r join F1_catalog.gold.dim_constructors d
          on r.constructor_id = d.constructor_id
        group by r.season,
        d.constructor_id,
        d.constructor_name,
        d.nationality)
select season,constructor_id,constructor_name,nationality,rank() over(partition by season order by total_points desc,number_of_wins desc) as standing,race_start,total_points,number_of_wins
from constructor_session_summary;
        

-- COMMAND ----------

