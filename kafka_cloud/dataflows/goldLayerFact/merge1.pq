let
  Source = Table.NestedJoin(price1, {"snapshot_date"}, dim_date, {"full_date"}, "dim_date", JoinKind.LeftOuter),
  #"Expanded dim_date" = Table.ExpandTableColumn(Source, "dim_date", {"date_key"}, {"date_key"})
in
  #"Expanded dim_date"
