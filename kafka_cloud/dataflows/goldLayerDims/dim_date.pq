let
  Source = date,
  #"Removed duplicates" = Table.Distinct(Source, {"full_date", "Year", "Month", "Month name", "Quarter", "Day"}),
  #"Added custom" = Table.AddColumn(#"Removed duplicates", "Custom", each Date.ToText([full_date], "MMddyyyy")),
  #"Changed column type" = Table.TransformColumnTypes(#"Added custom", {{"Custom", Int64.Type}}),
  #"Renamed columns" = Table.RenameColumns(#"Changed column type", {{"Custom", "date_key"}})
in
  #"Renamed columns"
