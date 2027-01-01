
# ON vs WHERE Inference {.dqlh}

For inner joins, the placement of conditions in `ON` versus `WHERE` is
semantically equivalent. For outer joins, it differs: `ON` conditions govern
the match while preserving nulls; `WHERE` conditions filter the result and
eliminate nulls.

Delightql infers placement from column references:

- **Condition references multiple tables** → `ON`
- **Condition references one table** → `WHERE`
```delightql
artist(*), album?(*),
  artist.artist_id = album.artist_id,   // two tables → ON
  album.title = "Greatest Hits"       // one table → WHERE
```
```sql
SELECT * FROM artist
  LEFT OUTER JOIN album
    ON artist.artist_id = album.artist_id
WHERE album.title = 'Greatest Hits';
```

The multi-table condition (`artist.artist_id = album.artist_id`) becomes the
join's `ON` clause. The single-table condition (`album.title = 'Greatest Hits'`)
becomes a `WHERE` filter -- artists with no albums, or with no album of that
title, are excluded.

To keep every artist while matching only albums of that title, constrain the
albums before the join: filter them in a stage of their own and make that
stage the optional member.
```delightql
album(*), title = "Greatest Hits" : hits
=====
artist(*), hits?(*.(artist_id))
```

