SELECT prefix, count(*) AS update_count
FROM bgp_updates
WHERE collector = 'rrc03'
  AND timestamp >= '2010-02-27 16:00:00'
  AND timestamp < '2010-02-27 16:05:00'
GROUP BY prefix
ORDER BY update_count DESC, prefix ASC
LIMIT 10;

