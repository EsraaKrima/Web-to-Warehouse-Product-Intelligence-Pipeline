let
  Source = streaming_cleaned,
  #"Removed columns" = Table.RemoveColumns(Source, {"in_stock", "date_downloaded", "price", "rating", "regular_price", "review_count", "seller_name", "is_synthetic", "snapshot_date", "source_file", "price_key", "produced_at"}),
  #"Removed duplicates" = Table.Distinct(#"Removed columns", {"brand_name", "name", "url", "asin"})
in
  #"Removed duplicates"
