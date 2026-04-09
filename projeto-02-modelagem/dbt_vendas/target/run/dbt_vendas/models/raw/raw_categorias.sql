
  
    

  create  table "vendas_db"."public_raw"."raw_categorias__dbt_tmp"
  
  
    as
  
  (
    select * from "vendas_db"."oltp"."categorias"
  );
  