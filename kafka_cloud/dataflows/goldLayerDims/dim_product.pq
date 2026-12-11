let
  Source = product,
  #"Added index" = Table.AddIndexColumn(Source, "Index", 1, 1, Int64.Type),
  #"Renamed columns" = Table.RenameColumns(#"Added index", {{"Index", "product_key"}})
in
  #"Renamed columns"
