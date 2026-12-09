let
  Source = Table.NestedJoin(Merge, {"asin"}, dim_product, {"asin"}, "dim_product", JoinKind.LeftOuter),
  #"Expanded dim_product" = Table.ExpandTableColumn(Source, "dim_product", {"product_key"}, {"product_key"})
in
  #"Expanded dim_product"
