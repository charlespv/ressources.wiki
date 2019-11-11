## Python

### Virtual env

```
Windows (dans le CMD) : `Disk:\\path\to\wrf-venv\Scripts\activate`
```

```
# MacOs : 
## Install 
pip install virtualenv

## Getting started 
cd my_project_folder
virtualenv name_of_your_venv
source name_of_your_venv/bin/activate 
deactivate

# Installer les dépendances.
`pip install -r requirements.txt`

## Après l'installation d'un module.
`pip freeze > requirements.txt`
```