let
  Source = streaming_cleaned,
  #"Removed columns" = Table.RemoveColumns(Source, {"brand_name", "date_downloaded", "name", "url", "seller_name"}),
  #"Removed duplicates" = Table.Distinct(#"Removed columns", {"in_stock", "price", "rating", "regular_price", "review_count", "is_synthetic", "asin", "snapshot_date", "source_file", "price_key", "produced_at"}),
  #"Added custom" = Table.AddColumn(#"Removed duplicates", "is_outlier", each if [price] > 500 then 1 else 0),
  #"Added custom 1" = Table.AddColumn(#"Added custom", "discount_pct", each if [regular_price] = null or [regular_price] = 0 or [price] = null then null
else (([regular_price] - [price]) / [regular_price]) * 100),
  #"Changed column type" = Table.TransformColumnTypes(#"Added custom 1", {{"is_outlier", Int64.Type}, {"discount_pct", type text}})
in
  #"Changed column type"
