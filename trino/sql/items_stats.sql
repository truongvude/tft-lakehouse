WITH item_placement AS (
    SELECT 
        t.item_key,
        AVG(p.placement) AS avg_placement,
		SUM(CASE WHEN p.placement <= 4 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS win_percent,
		SUM(CASE WHEN p.placement = 1 THEN 1 ELSE 0 END)*1.0/ COUNT(1) AS top1_percent,
		COUNT(1) AS frequency
    FROM gold.fact_units_items t
    JOIN gold.fact_participants_matches p
        ON t.match_id = p.match_id 
       AND t.player_ingame = p.player_ingame
    JOIN gold.dim_match m
        ON t.match_id = m.match_id
	WHERE {{ set }} AND {{ game_version }} AND {{ rank }}
    GROUP BY t.item_key
)


SELECT
    d.name,
    d.img_url,
    p.avg_placement,
	p.win_percent,
	p.top1_percent,
	p.frequency
FROM item_placement p
INNER JOIN gold.dim_item d ON p.item_key = d.item_key
ORDER BY avg_placement
