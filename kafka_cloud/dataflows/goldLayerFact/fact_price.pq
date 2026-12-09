let
  Source = Table.NestedJoin(#"Merge (2)", {"seller_name"}, dim_seller, {"seller_name"}, "dim_seller", JoinKind.LeftOuter),
  #"Expanded dim_seller" = Table.ExpandTableColumn(Source, "dim_seller", {"seller_key"}, {"seller_key"}),
  #"Removed columns" = Table.RemoveColumns(#"Expanded dim_seller", {"snapshot_date", "seller_name"})
in
  #"Removed columns"
