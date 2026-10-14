
# Tree Distinction {.dqlh}

Tree structures can serve as grouping columns, enabling aggregation alongside
hierarchical output:
```delightql
invoice(*)
  |> %( { billing_country,
          "invoices": ~> {invoice_id, invoice_date},
          billing_city } as invoices_by_country_and_city
          ~>
        sum:(total), count:(*) )
```


Other grouping columns may stand beside the tree. Each one splits the groups
further, so every tree holds only its own group's rows -- here, one tree per
country, city and customer:
```delightql
invoice(*)
  |> %( { billing_country, "invoices": ~> {invoice_id, invoice_date}, billing_city } as tree,
        customer_id
          ~>
        sum:(total), count:(*) )
```

