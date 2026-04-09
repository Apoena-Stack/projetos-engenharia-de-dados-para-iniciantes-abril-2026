
    
    

with child as (
    select sk_produto as from_field
    from "vendas_db"."public_olap"."fato_pedidos"
    where sk_produto is not null
),

parent as (
    select sk_produto as to_field
    from "vendas_db"."public_olap"."dim_produtos"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


