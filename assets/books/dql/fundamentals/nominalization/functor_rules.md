
# Functor rules {.dqlh}

A delightql functor (independent of usage -- i.e. table, function or semi-join) may be of three forms:

 - inchoate
 - argumentative
 - interior

## Inchoate {.dqlh}

An inchoate functor is the literal reference
to a ground relation GRELEX having nothing
internal to its parentheses.

```{.delightql .empty}
employee()
```

It names the relation without asking for any of its columns, so it selects
zero rows. Its columns are opaque: none can be addressed by name, only by
position. `employee(*)` activates them.

## Argumentative  {.dqlh}

## Interior {.dqlh}
