
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        status as value_field,
        count(*) as n_records

    from "vendas_db"."public_staging"."stg_pedidos"
    group by status

)

select *
from all_values
where value_field not in (
    'PENDENTE','ENVIADO','ENTREGUE','CANCELADO'
)



  
  
      
    ) dbt_internal_test