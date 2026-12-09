let
  Source = streaming_cleaned,
  #"Removed columns" = Table.RemoveColumns(Source, {"in_stock", "brand_name", "date_downloaded", "name", "price", "rating", "regular_price", "review_count", "url", "is_synthetic", "asin", "snapshot_date", "source_file", "price_key", "produced_at"}),
  #"Removed duplicates" = Table.Distinct(#"Removed columns", {"seller_name"})
in
  #"Removed duplicates"
