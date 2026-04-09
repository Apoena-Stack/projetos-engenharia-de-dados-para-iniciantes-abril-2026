
  
    

  create  table "vendas_db"."public_raw"."raw_vendedores__dbt_tmp"
  
  
    as
  
  (
    select * from "vendas_db"."oltp"."vendedores"
  );
  