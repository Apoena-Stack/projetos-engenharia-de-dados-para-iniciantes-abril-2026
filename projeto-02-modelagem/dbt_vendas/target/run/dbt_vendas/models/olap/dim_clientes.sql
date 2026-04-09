
  
    

  create  table "vendas_db"."public_olap"."dim_clientes__dbt_tmp"
  
  
    as
  
  (
    select
    id_cliente   as sk_cliente,
    nome_cliente,
    email,
    cidade,
    uf,
    data_cadastro
from "vendas_db"."public_staging"."stg_clientes"
where ativo = true
  );
  