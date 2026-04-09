
  
    

  create  table "vendas_db"."public_olap"."dim_produtos__dbt_tmp"
  
  
    as
  
  (
    select
    id_produto      as sk_produto,
    nome_produto,
    nome_categoria,
    preco_unitario,
    estoque
from "vendas_db"."public_staging"."stg_produtos"
where ativo = true
  );
  