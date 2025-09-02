source_SQL_scripts = {
"cfmdx_aircraft" : f"""(select acrft_model,acrft_status,tot_aircraft from (
(with Grand_Total
as
(with engine_model as (
--Get CFM56 and LEAP engine models
select e.id,e.name engine_model
	from edm_view.edm_entity_vw e
	where e.type='model' and taxonomy_hierarchy@>array[1000000010]
	and (e.source_key  like 'CFM56%' or e.source_key like 'LEAP%')
)
, model_rel as
(--get all model relationships
select left_entity,right_entity 
from  edm_view.edm_relationship_vw 
where type = 2
	union
select left_entity,(t->>'id')::int4 right_entity
from edm_view.edm_relationship_vw ,jsonb_array_elements(value->'alternateTemplates') t
where type=2
)
, air as (--Get all Aircraft instances based on Aircraft models linked to CFM56 and LEAP engine models
select distinct a.id
from edm_view.edm_entity_vw a 
inner join model_rel r
on r.left_entity=a.taxonomy_id
inner join engine_model em 
on r.right_entity=em.id
where a.type='instance' and a.taxonomy_hierarchy@>array[1000000009]
)
,aircraftType 
as
(
select split_part(e.source_key,'~',1) acrft_model
,edm_view.get_attribute_from_jsonb_array(e.value->'attributes', 'aircraftStatus')::integer ops
--,dl.lookup_code opeartion_status
,count(*)  tot_aircraft
from edm_view.edm_entity_vw e --, edm_view.edm_dap_lookup dl
where 
--edm_view.edm_get_attribute_from_jsonb_array(e.value->'attributes', 'aircraftStatus')::integer = dl.id
 e.type= 'instance' 
and e.taxonomy_hierarchy @> array[1000000009] 
and e.id  in (select id from air a)
group by 1,2
)
select  acrft_model ,dl.lookup_code acrft_status, tot_aircraft
from aircraftType a, edm_view.edm_dap_lookup_vw dl 
where a.ops=dl.id )
select acrft_model ,acrft_status,cast(tot_aircraft as int) tot_aircraft  from Grand_Total
union
select NULL::text AS acrft_model,NULL::text AS acrft_status,cast(sum(tot_aircraft) as int) tot_aircraft from Grand_Total
order by acrft_model NULLS last) ) a) as  tmp"""
}