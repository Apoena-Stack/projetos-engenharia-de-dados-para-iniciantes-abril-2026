
  
    

  create  table "vendas_db"."public_raw"."raw_itens_pedido__dbt_tmp"
  
  
    as
  
  (
    select * from "vendas_db"."oltp"."itens_pedido"
  );
  