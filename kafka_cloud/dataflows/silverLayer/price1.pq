let
  Source = streaming_cleaned,
  #"Removed columns" = Table.RemoveColumns(Source, {"brand_name", "date_downloaded", "name", "url"}),
  #"Removed duplicates" = Table.Distinct(#"Removed columns", {"in_stock", "price", "rating", "regular_price", "review_count", "seller_name", "is_synthetic", "asin", "snapshot_date", "source_file", "price_key", "produced_at"}),
  #"Added custom" = Table.TransformColumnTypes(Table.AddColumn(#"Removed duplicates", "is_outlier", each if [price] > 500 then 1 else 0), {{"is_outlier", Int64.Type}}),
  #"Added custom 1" = Table.TransformColumnTypes(Table.AddColumn(#"Added custom", "discount_pct", each if [regular_price] = null or [regular_price] = 0 or [price] = null then null
else (([regular_price] - [price]) / [regular_price]) * 100), {{"discount_pct", type number}})
in
  #"Added custom 1"
