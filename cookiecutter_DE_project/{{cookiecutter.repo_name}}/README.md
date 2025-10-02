# Data Engineering Template (Airflow + dbt + Python + Docker)

Este proyecto es un **template creado con Cookiecutter** para iniciar proyectos de ingeniería de datos con buenas prácticas.  
La idea es que sirva como **esqueleto inicial** para organizar los componentes principales: orquestación con Airflow, transformaciones con dbt, scripts en Python y manejo de datos en capas (Bronze, Silver, Gold).

---

## Estructura de carpetas

```text
{{ cookiecutter.project_slug }}/
├─ airflow/                  
│  ├─ dags/                  
│  └─ plugins/               
│
├─ dbt/                      
│  ├─ models/                
│  │  ├─ bronze/             
│  │  ├─ silver/             
│  │  └─ gold/               
│  ├─ seeds/                 
│  └─ macros/                
│
├─ src/                      
│  └─ utils/                 
│
├─ data/                     
│  ├─ raw/                   
│  ├─ interim/               
│  └─ processed/             
│
└─ notebooks/                
