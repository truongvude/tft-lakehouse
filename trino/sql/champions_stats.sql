with champion_placement AS (
	SELECT u.champion_key, 
		AVG(p.placement) AS avg_placement,
		SUM(CASE WHEN p.placement <= 4 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS win_percent,
		SUM(CASE WHEN p.placement = 1 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS top1_percent,
		COUNT(1) AS frequency
	FROM gold.fact_units u
	JOIN gold.fact_participants_matches p
	ON u.match_id = p.match_id AND u.player_ingame = p.player_ingame
	JOIN gold.dim_match m
	ON u.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
	GROUP BY u.champion_key
	)

SELECT d.name, d.img_url, p.avg_placement, p.win_percent, p.top1_percent, p.frequency
FROM champion_placement p
JOIN gold.dim_champion d
ON p.champion_key = d.champion_key