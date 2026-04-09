
  
    

  create  table "vendas_db"."public_raw"."raw_clientes__dbt_tmp"
  
  
    as
  
  (
    select * from "vendas_db"."oltp"."clientes"
  );
  