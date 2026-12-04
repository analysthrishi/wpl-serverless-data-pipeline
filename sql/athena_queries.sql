-- Run these in Athena with the database set to "wpl".
-- Super-over balls are excluded from career stats.

-- 1. Sanity check: matches loaded per season
SELECT season, COUNT(*) AS matches
FROM matches
GROUP BY season
ORDER BY season;

-- 2. Top run scorers (with strike rate)
SELECT batter,
       SUM(runs_batter)                                        AS runs,
       COUNT_IF(wides = 0)                                     AS balls_faced,
       ROUND(100.0 * SUM(runs_batter) / COUNT_IF(wides = 0), 1) AS strike_rate
FROM deliveries
WHERE NOT is_super_over
GROUP BY batter
ORDER BY runs DESC
LIMIT 15;

-- 3. Top wicket takers (with economy)
SELECT bowler,
       COUNT_IF(bowler_wicket)                                              AS wickets,
       SUM(runs_batter + wides + noballs)                                   AS runs_conceded,
       ROUND(6.0 * SUM(runs_batter + wides + noballs) / COUNT_IF(is_legal_ball), 2) AS economy
FROM deliveries
WHERE NOT is_super_over
GROUP BY bowler
HAVING COUNT_IF(is_legal_ball) >= 60   -- at least 10 overs bowled
ORDER BY wickets DESC
LIMIT 15;

-- 4. Team win counts by season
SELECT season, winner, COUNT(*) AS wins
FROM matches
WHERE winner IS NOT NULL
GROUP BY season, winner
ORDER BY season, wins DESC;

-- 5. Does winning the toss help?
SELECT toss_decision,
       COUNT(*)                                AS matches,
       COUNT_IF(toss_winner = winner)          AS toss_winner_won,
       ROUND(100.0 * COUNT_IF(toss_winner = winner) / COUNT(*), 1) AS pct
FROM matches
WHERE winner IS NOT NULL
GROUP BY toss_decision;

-- 6. Run rate by phase (powerplay / middle / death)
SELECT CASE WHEN over <= 6 THEN '1 powerplay (1-6)'
            WHEN over <= 15 THEN '2 middle (7-15)'
            ELSE '3 death (16-20)' END             AS phase,
       ROUND(6.0 * SUM(runs_total) / COUNT_IF(is_legal_ball), 2) AS run_rate,
       COUNT_IF(is_wicket)                         AS wickets
FROM deliveries
WHERE NOT is_super_over
GROUP BY 1
ORDER BY 1;
