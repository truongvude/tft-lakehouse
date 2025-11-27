with companion_placement AS (
	SELECT 
		c.companion_key, 
		AVG(p.placement) AS avg_placement,
		SUM(CASE WHEN p.placement <= 4 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS win_percent,
		SUM(CASE WHEN p.placement = 1 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS top1_percent,
		COUNT(1) AS frequency
	FROM 
		gold.fact_companions_players c
	JOIN
		gold.fact_participants_matches p
	ON 
		c.match_id = p.match_id
	AND 
		c.player_ingame = p.player_ingame
	JOIN
		gold.dim_match m ON c.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
	GROUP BY
		c.companion_key
		)

SELECT dp.name, dp.img_url, cp.avg_placement, cp.win_percent, cp.top1_percent, cp.frequency
FROM companion_placement cp
JOIN gold.dim_companion dp 
ON cp.companion_key = dp.companion_key