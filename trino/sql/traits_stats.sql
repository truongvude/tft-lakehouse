with trait_placement AS (
	SELECT 
		t.trait_key, 
		AVG(p.placement) AS avg_placement,
		SUM(CASE WHEN p.placement <= 4 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS win_percent,
		SUM(CASE WHEN p.placement = 1 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS top1_percent,
		COUNT(1) AS frequency
	FROM gold.fact_traits_players t
	JOIN gold.fact_participants_matches p
	ON t.match_id = p.match_id AND t.player_ingame = p.player_ingame
	JOIN gold.dim_match m
	ON t.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
	GROUP BY t.trait_key
	)

SELECT 
	d.origin_name, 
	d.img_url, 
	AVG(p.avg_placement) AS avg_placement,
	AVG(win_percent) AS win_percent,
	AVG(top1_percent) AS top1_percent,
	SUM(frequency) AS frequency
FROM trait_placement p
JOIN gold.dim_trait d
ON p.trait_key = d.trait_key
GROUP BY d.origin_name, d.img_url