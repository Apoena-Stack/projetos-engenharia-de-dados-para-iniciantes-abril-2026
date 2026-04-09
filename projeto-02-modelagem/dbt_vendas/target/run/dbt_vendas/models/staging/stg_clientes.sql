
  
    

  create  table "vendas_db"."public_staging"."stg_clientes__dbt_tmp"
  
  
    as
  
  (
    select
    id_cliente,
    trim(initcap(nome))    as nome_cliente,
    lower(trim(email))     as email,
    trim(telefone)         as telefone,
    initcap(trim(cidade))  as cidade,
    upper(trim(estado))    as uf,
    data_cadastro::date    as data_cadastro,
    ativo::boolean         as ativo
from "vendas_db"."public_raw"."raw_clientes"
where id_cliente is not null
  );
  