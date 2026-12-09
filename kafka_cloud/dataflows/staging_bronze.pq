let
  Source = Lakehouse.Contents([HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "ba090d64-ebdf-45e2-aba3-5b9771024bfb"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "f14e23b2-442b-4d9b-b76e-48a361f56ca4"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "streaming", ItemKind = "Table"]}[Data],
  #"Changed column type" = Table.TransformColumnTypes(#"Navigation 3", {{"is_synthetic", Int64.Type}}),
  #"Renamed columns" = Table.RenameColumns(#"Changed column type", {{"brandName", "brand_name"}}),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Renamed columns", {{"price", type number}}),
  #"Renamed columns 1" = Table.RenameColumns(#"Changed column type 1", {{"regularPrice", "regular_price"}}),
  #"Changed column type 2" = Table.TransformColumnTypes(#"Renamed columns 1", {{"regular_price", type number}}),
  #"Renamed columns 2" = Table.RenameColumns(#"Changed column type 2", {{"ratingValue", "rating"}}),
  #"Changed column type 3" = Table.TransformColumnTypes(#"Renamed columns 2", {{"rating", type number}, {"reviewCount", Int64.Type}}),
  #"Renamed columns 3" = Table.RenameColumns(#"Changed column type 3", {{"reviewCount", "review_count"}, {"dateDownloaded", "observation_date"}}),
  #"Changed column type 4" = Table.TransformColumnTypes(#"Renamed columns 3", {{"observation_date", type datetime}}),
  #"Renamed columns 4" = Table.RenameColumns(#"Changed column type 4", {{"availability", "in_stock"}, {"observation_date", "date_downloaded"}}),
  #"Changed column type 5" = Table.TransformColumnTypes(#"Renamed columns 4", {{"snapshot_date", type date}, {"produced_at", type datetime}})
in
  #"Changed column type 5"
