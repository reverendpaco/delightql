# Distinct and Group By {.dqlh}


Distinct and group by are congruent operations. Their similarity is often a source of confusion:

```sql
select
  title
from employee
  group by title;

-- Produces the same result as:

select
  distinct title
from employee;
```

Delightql reflects this congruence with unified syntax.
