
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with child as (
    select sk_vendedor as from_field
    from "vendas_db"."public_olap"."fato_pedidos"
    where sk_vendedor is not null
),

parent as (
    select sk_vendedor as to_field
    from "vendas_db"."public_olap"."dim_vendedor"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null



  
  
      
    ) dbt_internal_test