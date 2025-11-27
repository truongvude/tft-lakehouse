with trait_placement AS (
	SELECT d.name, t.match_id, t.player_ingame, p.placement
	FROM gold.fact_traits_players t
	JOIN gold.fact_participants_matches p 
	ON t.match_id = p.match_id AND t.player_ingame = p.player_ingame
	JOIN gold.dim_trait d
	ON t.trait_key = d.trait_key
	JOIN gold.dim_match m
	ON t.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
	),

	traits_placement AS (
	SELECT 
		ARRAY_AGG(name ORDER BY name DESC) as traits, 
		AVG(placement) AS player_placement,
		match_id, player_ingame
	FROM trait_placement
	GROUP BY match_id, player_ingame
	),

	unit_placement AS (
	SELECT d.name, u.match_id, u.player_ingame, p.placement
	FROM gold.fact_units u
	JOIN gold.fact_participants_matches p 
	ON u.match_id = p.match_id AND u.player_ingame = p.player_ingame
	JOIN gold.dim_champion d
	ON u.champion_key = d.champion_key
	JOIN gold.dim_match m
	ON u.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
	),

	units_placement AS (
	SELECT 
		ARRAY_AGG(name ORDER BY name DESC) as units,
		AVG(placement) AS player_placement,
		match_id, player_ingame
	FROM unit_placement
	GROUP BY match_id, player_ingame
	)


SELECT
	tp.traits, up.units,
	AVG(tp.player_placement) AS avg_placement,
	SUM(CASE WHEN tp.player_placement <= 4 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS win_percent, 
	SUM(CASE WHEN tp.player_placement = 1 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS top1_percent, 
	COUNT(1) AS total_comps
FROM traits_placement tp
JOIN units_placement up
ON tp.match_id = up.match_id AND tp.player_ingame = up.player_ingame
GROUP BY traits, units
HAVING COUNT(1) > 1000 AND AVG(tp.player_placement) < 4
ORDER BY total_comps DESC, avg_placement