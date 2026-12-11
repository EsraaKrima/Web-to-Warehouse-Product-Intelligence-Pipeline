let
  Source = streaming_cleaned,
  #"Removed columns" = Table.RemoveColumns(Source, {"in_stock", "brand_name", "name", "price", "rating", "regular_price", "review_count", "seller_name", "url", "is_synthetic", "asin", "snapshot_date", "source_file", "price_key", "produced_at"}),
  #"Removed duplicates" = Table.Distinct(#"Removed columns", {"date_downloaded"}),
  #"Inserted year" = Table.AddColumn(#"Removed duplicates", "Year", each Date.Year([date_downloaded]), type nullable number),
  #"Changed column type" = Table.TransformColumnTypes(#"Inserted year", {{"Year", Int64.Type}}),
  #"Inserted month" = Table.AddColumn(#"Changed column type", "Month", each Date.Month([date_downloaded]), type nullable number),
  #"Inserted month name" = Table.AddColumn(#"Inserted month", "Month name", each Date.MonthName([date_downloaded]), type nullable text),
  #"Inserted quarter" = Table.AddColumn(#"Inserted month", "Quarter", each Date.QuarterOfYear([date_downloaded]), type nullable number),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Inserted quarter", {{"Quarter", Int64.Type}, {"Month", Int64.Type}}),
  #"Inserted day" = Table.AddColumn(#"Changed column type 1", "Day", each Date.Day([date_downloaded]), type nullable number),
  #"Changed column type 2" = Table.TransformColumnTypes(#"Inserted day", {{"Day", Int64.Type}}),
  #"Renamed columns" = Table.RenameColumns(#"Changed column type 2", {{"date_downloaded", "full_date"}}),
  #"Changed column type 3" = Table.TransformColumnTypes(#"Renamed columns", {{"full_date", type date}})
in
  #"Changed column type 3"
