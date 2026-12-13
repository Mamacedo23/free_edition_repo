# Guía práctica GH-200: GitHub Actions + Databricks (3 proyectos sobre `free_edition_repo`)

Guía para hacer los 3 proyectos de la propuesta **escribiendo tú el código**, sobre el bundle `bundle_fe` de este repo (Databricks Free Edition). Aquí no hay YAML terminado: hay pasos, pistas (nombres de claves, comandos, documentación) y comprobaciones para saber si vas bien.

**Cómo usar esta guía**

1. Antes de cada proyecto, responde las preguntas de "¿Lo manejas?" de sus conceptos nuevos (§7 de `propuesta.md`). Si alguna es "no", lee esa mini-teoría.
2. Avanza paso a paso. Cada paso termina en un **✅ Checkpoint**: no pases al siguiente hasta cumplirlo.
3. Si te atascas: mira **Pistas** y **Errores típicos**; si sigue sin salir, pregunta indicando el paso ("P1 · Paso 5") y pega el error.
4. Al final de cada proyecto, responde las **Preguntas de examen** sin mirar.

> `propuesta.md` tiene el YAML de referencia (con el ejemplo "ventas"). Úsalo para **comparar después** de cada paso, no antes.

## Mapa del repo al terminar

```text
free_edition_repo/
├── .github/
│   ├── actions/setup-databricks-uv/action.yml   # P3 · acción compuesta
│   └── workflows/
│       ├── p1-ci.yml                            # P1 (se desactiva al adoptar P3)
│       ├── p2-backfill.yml                      # P2
│       ├── _deploy-bundle.yml                   # P3 · reutilizable
│       └── p3-release.yml                       # P3 · orquestador
├── databricks.yml                               # targets dev / cert / prod
├── resources/
│   ├── pipeline_elt_compras.job.yml             # tu pipeline de notebooks (ya existe)
│   └── wheel_jobs.yml                           # P1-P3 · jobs del wheel (etl, backfill, smoke)
├── scripts/plan_backfill.py                     # P2
├── src/
│   ├── pipeline_etl_compras/*.ipynb             # tus notebooks (no se tocan)
│   └── bundle_fe/                               # P1 · paquete Python testeable
│       ├── __init__.py
│       ├── etl.py  backfill.py  smoke.py
├── tests/ (conftest.py, test_etl.py)
├── docs/GUIA_GH200.md                           # esta guía
├── pyproject.toml
└── uv.lock
```

**Idea clave:** los notebooks siguen desplegándose como hasta ahora (el bundle los despliega junto con todo lo demás). Lo nuevo es un **paquete Python `bundle_fe`** con lógica testeable, que se empaqueta como wheel y se ejecuta con jobs `python_wheel_task`. Eso es lo que el CI prueba, construye y despliega.

---

## Adaptaciones a tu entorno

| Tema | Propuesta | En tu caso |
|---|---|---|
| Compute | `job_clusters` con `new_cluster` | **Solo serverless.** Los jobs del wheel usan `environments` (`environment_key`, `spec`, `dependencies` con el wheel) y cada task referencia un `environment_key`. |
| Workspaces | dev, cert, prod | Tienes **dev** y **prod**. **cert** será un tercer target en el workspace de dev, con catálogo propio (`personal_cert`). |
| Tests | PySpark local | El repo viene con la plantilla de **Databricks Connect** (los tests se conectan al workspace). Para el CI usaremos **PySpark local** (rápido, sin credenciales, sin gastar cuota). Ojo: `pyspark` y `databricks-connect` **no pueden convivir** en el mismo entorno. Ver P1 · Paso 1. |
| Auth P1/P2 | SP con OAuth M2M | Comprueba si Free Edition te deja crear un service principal con **OAuth secret**. Plan B: un PAT en `DATABRICKS_TOKEN`. |
| Auth P3 (OIDC) | Federation policy | Se configura a nivel de **cuenta** y Free Edition no da consola de cuenta. Lo verificamos en P3; si no es posible, plan B con secrets. |
| Visibilidad del repo | — | El repo es **privado**. Para P1 da igual (secrets de repo funcionan). Para **P2/P3** necesitas environments con *required reviewers*, y en plan gratuito eso solo existe en repos **públicos**. Decide antes de P2 (ver P2 · Paso 0). |

---

## Paso 0 (antes de P1): dejar el repo listo para un CI

Ahora mismo casi todo el repo está sin commitear (solo `README.md` está en git) y hay 4 cosas que romperían un CI en Linux.

1. **Quita `profile:` de los targets de `databricks.yml`.** En el runner no existe tu `~/.databrickscfg`, y si el bundle exige un perfil la CLI falla aunque le pases credenciales por variables de entorno. En local, pasa el perfil por comando: `databricks bundle validate -t dev -p fe-default`.
2. **Cambia las rutas de los notebooks a `/`.** En `resources/pipeline_elt_compras.job.yml` las rutas usan `..\src\...` (barra invertida de Windows). En el runner Linux eso no es un separador de carpetas. Usa `../src/...`.
3. **Quita correos en duro** (piensa en el día que el repo sea público):
   - en `databricks.yml` (`root_path` y `permissions` de prod): busca la variable de sustitución de bundles que da el usuario actual (`${workspace.current_user...}`), o deja `permissions` para más adelante;
   - en el job, el parámetro `send_to`: conviértelo en una **variable del bundle** con un default neutro y dale el valor real por target.
4. **Ajusta el `.gitignore`**: añade `reports/` y `.pytest_cache/`. Revisa `.vscode/` (no tiene secretos; puedes commitearlo o ignorarlo, tú decides).
5. Comprueba en local que todo sigue funcionando: `databricks bundle validate -t dev -p fe-default` y `-t prod -p fe-prod`.
6. **No commitees todavía `tests/` ni el `pyproject.toml` tal cual**: referencian `bundle_fe.main` y `bundle_fe.taxis`, que no existen (restos de la plantilla). Lo arreglas en P1 · Paso 1. El resto (bundle, notebooks, `.gitignore`) sí: haz un commit en `main` y `git push`.

✅ **Checkpoint:** `bundle validate` funciona para dev y prod sin `profile:` en el YAML, y el push a `main` está hecho.

---

# Proyecto 1 (básico): CI del paquete + deploy a dev

**Objetivo:** cada PR a `main` ejecuta lint y tests; cada push a `main` construye el wheel una sola vez, lo sube como artifact y despliega el bundle en dev; si lanzas el workflow a mano, opcionalmente ejecuta el job del wheel.

**Conceptos nuevos:** C1 Secrets + service principal · C2 `permissions` del `GITHUB_TOKEN` · C3 Artifacts.
**Repasas:** triggers, inputs, outputs de step y de job, caché, `if:`, `needs:`.
**Workflow:** `.github/workflows/p1-ci.yml` (3 jobs: `test` → `build` → `deploy-dev`).

**Trabaja en una rama** (`feat/p1-ci`) y abre un PR: así pruebas el trigger `pull_request` antes de mergear.

### Paso 1. El paquete `bundle_fe` y los tests

1. Crea `src/bundle_fe/__init__.py` y `src/bundle_fe/etl.py`. Con hatchling y layout `src/`, el paquete se detecta por el nombre del proyecto.
2. En `pyproject.toml`:
   - `requires-python`: comprueba que incluye la versión que usarás en CI (hoy `>=3.10,<3.13`).
   - `[project.scripts]`: sustituye `main` por un entry point `etl` → `bundle_fe.etl:main`.
   - Decide qué pasa con `databricks-connect`. Recomendación: sácalo del grupo `dev` a un grupo propio (por ejemplo `connect`) y mete `pyspark` en `dev`. Como no pueden convivir, busca en la doc de uv cómo declarar **grupos en conflicto** (`[tool.uv] conflicts`). `databricks-dlt` también lo puedes mover a ese grupo.
3. Borra `tests/sample_taxis_test.py` y reescribe `tests/conftest.py`: un fixture de sesión con una `SparkSession` **local** (`local[2]`), sin `DatabricksSession`. Si quieres conservar `load_fixture` (carga CSV/JSON desde `fixtures/`), adáptalo al nuevo fixture: es útil.
4. `uv sync` para regenerar `uv.lock` y **commitéalo**.

✅ **Checkpoint:** `uv sync` termina sin errores y `uv run python -c "import pyspark"` funciona.

### Paso 2. La lógica y su test

1. En `src/bundle_fe/etl.py` separa:
   - Una **función pura** que reciba un DataFrame y devuelva otro. Idea: saca a una función alguna regla de tus notebooks (una validación de calidad de bronze, o un agregado de compras por fecha y proveedor). Es la que se testea.
   - `main()` que lea `--catalog` (y `--schema` si lo necesitas) con `argparse`, obtenga la `SparkSession` con `getOrCreate()`, lea una tabla, aplique la función y escriba el resultado.
2. En `tests/test_etl.py`, crea un DataFrame pequeño a mano (o un CSV en `fixtures/`), aplica la función y comprueba el resultado.
3. `uv run ruff check src tests` y `uv run pytest -q`.

**Errores típicos:**
- En Windows, PySpark necesita **Java** (`java -version`) y suele dar guerra. Si no sale en 15 minutos, déjalo: los tests correrán en `ubuntu-latest`, que trae Java. Lo verás en el Paso 5.
- Si PySpark no funciona con tu Python, prueba con 3.11 o con otra versión de PySpark. Anota la combinación que funciona: será el default de `python_version`.
- `ruff` revisará `src` y `tests`, no los notebooks; si quieres incluirlos, decide tú.

✅ **Checkpoint:** ruff limpio y al menos 1 test en verde (en local, o en CI si Java no coopera).

### Paso 3. El job del wheel en el bundle

1. **No** añadas una sección `artifacts` a `databricks.yml`: el wheel lo construye el CI y llega en `./dist` ("build once, deploy many").
2. Crea `resources/wheel_jobs.yml` con un job `etl_compras_wheel` (nombre con `${bundle.target}`): una task `python_wheel_task` (`package_name: bundle_fe`, `entry_point: etl`, parámetros con `${var.catalog}`/`${var.schema}`) que use un **environment serverless** cuyas `dependencies` apunten al wheel en `../dist/`.
3. Prueba desde local: `uv build --wheel --out-dir dist`, luego `databricks bundle validate|deploy -t dev -p fe-default` y `databricks bundle run etl_compras_wheel -t dev -p fe-default`.

**Pistas:** busca "python wheel task serverless" y "bundle environments dependencies" en la doc de Databricks. Si el comodín `*.whl` no se acepta en `dependencies`, prueba con el nombre exacto y luego piensa cómo generalizarlo.

✅ **Checkpoint:** en el workspace dev aparecen tus dos jobs (el de notebooks y el del wheel) y un run del wheel termina en verde.

### Paso 4. Identidad para el CI (C1)

1. En el workspace dev crea un **service principal** (`sp-github-dev`) y genérale un **OAuth secret**. Guarda el *Client ID* y el *Secret* (el secret solo se muestra una vez).
2. Dale permisos: acceso al workspace, uso del catálogo/esquema de dev (crear tablas) y uso de serverless.
3. En GitHub: *Settings → Secrets and variables → Actions → Repository secrets*: `DATABRICKS_DEV_CLIENT_ID` y `DATABRICKS_DEV_CLIENT_SECRET`.
4. Pruébalo en local **sin tu perfil**. En PowerShell: `$env:DATABRICKS_HOST = "..."`, `$env:DATABRICKS_CLIENT_ID = "..."`, `$env:DATABRICKS_CLIENT_SECRET = "..."`, y luego `databricks bundle validate -t dev` (sin `-p`).

**Plan B:** si no puedes crear el OAuth secret, genera un PAT y guárdalo como `DATABRICKS_DEV_TOKEN`; en el workflow, la CLI lo lee de `DATABRICKS_TOKEN`.

**Nota:** en `mode: development`, cuando despliegue el SP verás los recursos con el prefijo `[dev sp-github-dev]`, separados de tu copia personal `[dev tu_usuario]`. Es lo esperado.

✅ **Checkpoint:** `bundle validate` funciona autenticado como el SP.

### Paso 5. Workflow, parte 1: cabecera + job `test`

Crea `.github/workflows/p1-ci.yml` con:

1. **`name`**.
2. **`on`**:
   - `pull_request` y `push` a `main`, con filtro `paths` (`src/bundle_fe/**`, `tests/**`, `pyproject.toml`, `uv.lock`, `databricks.yml`, `resources/**`). ¿Quieres que un cambio en un notebook dispare el deploy? Decide si añadir `src/pipeline_etl_compras/**`.
   - `workflow_dispatch` con 2 inputs: `run_job` (boolean, default false) y `python_version` (choice).
3. **`permissions`** de workflow: solo lectura de contenido (C2).
4. **`env`** de workflow: `PYTHON_VERSION` = input o, si no existe (push/PR), un default. Pista: operador `||`.
5. **Job `test`** (`ubuntu-latest`):
   - `actions/checkout@v7`.
   - `astral-sh/setup-uv@v10.4.2` con `id`, caché activada, `cache-dependency-glob` y la versión de Python.
   - Un step que **imprima** el output `cache-hit` del anterior.
   - `uv sync` con lockfile congelado y el grupo dev (y sin el grupo de connect).
   - ruff.
   - pytest con informe **JUnit XML** en `reports/`.
   - `actions/upload-artifact@v7` del informe, que se suba **aunque fallen los tests**, con la versión de Python en el nombre y retención corta (C3).

**Gotchas:**
- El filtro `paths` **no incluye el propio workflow**: si solo cambias el YAML, no se dispara. Mientras lo desarrollas, añade temporalmente `.github/workflows/p1-ci.yml` a `paths`.
- `workflow_dispatch` solo aparece en la pestaña Actions cuando el workflow **ya está en `main`**.
- Los inputs nunca se interpolan dentro de `run:`; pásalos por `env:`.

✅ **Checkpoint:** en el PR, el job `test` corre en verde y aparece el artifact `junit-py3.xx`.

### Paso 6. Workflow, parte 2: job `build`

1. `needs: test`.
2. `outputs` del job: `wheel_version` y `wheel_name`, tomados de un step con `id: meta`.
3. Steps: checkout, setup-uv con caché, construir el wheel en `dist/` y el step `meta`, que calcula la versión (`uv version --short`) y el nombre del `.whl` y los escribe en **`$GITHUB_OUTPUT`**.
4. Sube el wheel como artifact `wheel`, que **falle si no hay archivos**, con retención corta.

**Para pensar:** ¿por qué el JUnit se sube con `if: always()` y el wheel no?

✅ **Checkpoint:** 2 artifacts en el run y el nombre del wheel visible en el log de `meta`.

### Paso 7. Workflow, parte 3: job `deploy-dev`

1. `needs: build`.
2. `if:` de job: solo con `push` o `workflow_dispatch`.
3. `env` de job: `DATABRICKS_HOST` (no es secreto) y las credenciales desde `secrets.*` (C1).
4. Steps: checkout → `actions/download-artifact@v8` (`wheel` → `dist/`) → `databricks/setup-cli@v1.31.0` → `bundle validate -t dev` → `bundle deploy -t dev` (imprimiendo antes nombre y versión del wheel desde `needs.build.outputs`, vía `env:`) → `bundle run etl_compras_wheel -t dev` solo si `run_job`.

**Para pensar:** en un push, `inputs.run_job` no existe. ¿Qué valor tiene y qué hace el `if:` con él?

✅ **Checkpoint:** mergea el PR → en el push a `main` corren los 3 jobs y en el workspace ves los jobs `[dev sp-github-dev] ...`.

### Paso 8. Verificación final de P1

- [ ] **Cache miss → hit:** primer run `false`; re-run sin tocar `uv.lock` → `true`; cambia una dependencia → `false`.
- [ ] **PR sin deploy:** en un PR, `deploy-dev` aparece *skipped*.
- [ ] **Output entre jobs:** el log de deploy muestra nombre y versión del wheel.
- [ ] **Artifact con fallo:** rompe un test → `test` falla, el JUnit se sube igual, `build` y `deploy-dev` omitidos.
- [ ] **Step condicional:** manual con `run_job=false` (omitido) y `true` (URL del run en Databricks).
- [ ] **Experimento C2:** quita `permissions` y mira en "Set up job" la sección *GITHUB_TOKEN Permissions*; vuelve a ponerlo y compara.

### Preguntas de examen P1

1. Declaras `permissions: contents: read`. ¿Qué valor tiene `issues`?
2. ¿Puedes usar `secrets.X` directamente en un `if:`? ¿Cómo lo resolverías?
3. Un PR desde un **fork** a un repo público: ¿recibe `DATABRICKS_DEV_CLIENT_SECRET`?
4. Artifact vs caché: ¿cuál usarías para pasar el wheel de `build` a `deploy-dev`, y por qué no la otra?
5. ¿Qué pasa si dos jobs de una matriz suben un artifact con el mismo `name`?
6. ¿Por qué el output de un job es siempre un string?

---

# Proyecto 2 (intermedio): backfill manual parametrizado (dev / cert / prod)

**Objetivo:** reprocesar un rango de meses de compras a demanda: un job de matriz por mes, paralelismo limitado, canario en cert antes de prod, aprobación manual en prod y nunca dos backfills a la vez sobre el mismo workspace.

**Conceptos nuevos:** C4 Environments · C5 Matrices dinámicas · C6 Concurrency.
**Archivos:** `scripts/plan_backfill.py`, `src/bundle_fe/backfill.py`, job `backfill_compras` en `resources/wheel_jobs.yml`, `.github/workflows/p2-backfill.yml`.

### Paso 0. Decidir la visibilidad del repo

Opciones:
- **Hacerlo público (recomendado):** tienes environments con *required reviewers* y *deployment branches*. Antes, revisa que no queden correos ni hosts que no quieras exponer, **también en el historial de git**.
- **Dejarlo privado:** en plan gratuito no tendrás reglas de protección en environments. Podrás practicar matrices y concurrency, pero la aprobación de prod solo como teoría.

### Paso 1. Ampliar el bundle

1. Añade a `databricks.yml` el target `cert` (host de **dev**, `mode: production`, catálogo `personal_cert`, `root_path` propio).
2. `src/bundle_fe/backfill.py`: `main()` con `--catalog`, `--start-month`, `--end-month`, `--dry-run`, y su entry point `backfill`. Que reprocese tu tabla de compras para ese rango de meses.
3. Job `backfill_compras` con **job parameters** (`start_month`, `end_month`, `dry_run`) pasados a la task con `{{job.parameters.<nombre>}}`.
4. Prueba en local: `databricks bundle run backfill_compras -t dev -p fe-default --params "start_month=...,end_month=...,dry_run=true"`.

✅ **Checkpoint:** el job de backfill existe en dev, cert y prod, y acepta `--params`.

### Paso 2. Environments en GitHub (C4)

1. Crea `dev`, `cert` y `prod`.
2. En cada uno: **variable** `DATABRICKS_HOST` y **secrets** `DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` del SP de ese workspace (prod necesita su propio SP en el workspace prod).
3. En `prod`: *Required reviewers* (tú; desmarca "Prevent self-review" si eres el único) y *Deployment branches* = solo `main`.

**Para pensar:** ¿qué pasa si en el YAML escribes `environment: prd` por error?

### Paso 3. Script de planificación

`scripts/plan_backfill.py`:
- Lee `START_MONTH` y `END_MONTH` del **entorno**.
- Valida `YYYY-MM` e inicio ≤ fin; si no, sale con código ≠ 0.
- Genera la lista de meses (cuidado con el cambio de año) con un máximo razonable.
- Escribe en `$GITHUB_OUTPUT`: `months` (JSON), `first_month` y `count`.

Pruébalo en local apuntando `GITHUB_OUTPUT` a un fichero temporal.

✅ **Checkpoint:** `2025-11..2026-02` da 4 meses y un rango inválido falla.

### Paso 4. Workflow `p2-backfill.yml`: cabecera + `concurrency` + `plan`

1. Solo `workflow_dispatch` con 5 inputs de 4 tipos: `target` (choice), `start_month` y `end_month` (string, obligatorios), `max_parallel` (number), `dry_run` (boolean).
2. `permissions` mínimos.
3. **`concurrency`** (C6): grupo que dependa del target, **sin** cancelar el que está en curso (¿por qué en un backfill?).
4. Job `plan`: checkout, setup-uv **sin** su caché, y **`actions/cache@v6`** con `path` de la caché de uv, `key` = `runner.os` + `hashFiles('uv.lock')`, y `restore-keys`. Step que imprima `cache-hit`. Step del script (inputs por `env:`). Expón los 3 outputs.

### Paso 5. Job `canary-cert`

- Depende de `plan`; solo si `target == 'prod'` **y** la ref es `refs/heads/main`.
- `environment: cert`, credenciales desde `vars` y `secrets` del environment.
- Valida en cert y lanza el backfill **solo del primer mes** con `dry_run=false`.

### Paso 6. Job `backfill` con matriz dinámica (C5)

- `needs`: `plan` y `canary-cert`.
- `if:`: plan OK **y** (target ≠ prod **o** (main **y** canario `success`)).
  - **Trampa:** si `canary-cert` se omite, el job que depende de él también se omite… salvo que uses una función de estado. ¿Cuál?
- `environment` dinámico desde el input `target`.
- `strategy`: `fail-fast: false`, `max-parallel` desde el input (pista: `fromJSON`), `matrix.month` desde el output JSON de `plan`.
- Nombre del job con el mes y el target; un step que lance el backfill de ese mes, todo vía `env:`.

✅ **Checkpoint:** 4 meses con `max_parallel=2` → 4 jobs y nunca más de 2 a la vez.

### Paso 7. Job `report`

- Depende de los 3 jobs y se ejecuta **siempre**.
- Imprime número de meses y el `result` del canario y del backfill.
- Un step final que **falle** si el backfill o el canario fallaron.

### Paso 8. Verificación final de P2

- [ ] Matriz expandida y `max-parallel` respetado.
- [ ] `target=dev`: canario *skipped* y backfill corre igual.
- [ ] `target=prod` desde `feature/x`: canario y backfill *skipped*.
- [ ] `target=prod` desde `main`: canario primero; matriz en *Waiting for review*.
- [ ] Concurrency: dos backfills seguidos sobre `cert` → el segundo *Pending*; lanza un tercero: ¿qué pasa con el segundo?
- [ ] Un mes falla a propósito → los demás siguen y `report` termina en rojo.

### Preguntas de examen P2

1. Valor por defecto de `fail-fast` y máximo de jobs por matriz.
2. En un grupo de concurrency, ¿cuántos en ejecución y cuántos pendientes?
3. ¿Cuándo recibe el job los secrets de un environment protegido?
4. Mismo secret a nivel organización, repo y environment: ¿cuál gana?
5. ¿Por qué hace falta `fromJSON` para la matriz?
6. ¿Qué es *script injection* y cómo lo evitaste?

---

# Proyecto 3 (avanzado): release promovido dev → cert → prod

**Objetivo:** el **mismo commit y el mismo wheel** recorre dev → cert (con smoke test) → prod (solo desde `main`, con cert validado y aprobación). Los pasos repetidos van a una acción compuesta y el deploy a un workflow reutilizable llamado 3 veces. Autenticación por OIDC si Free Edition lo permite.

**Conceptos nuevos:** C7 Workflows reutilizables · C8 Acciones compuestas · C9 OIDC.
**Archivos:** `src/bundle_fe/smoke.py`, job `smoke_test`, `.github/actions/setup-databricks-uv/action.yml`, `.github/workflows/_deploy-bundle.yml`, `.github/workflows/p3-release.yml`.

### Paso 1. Smoke test en Databricks

- `src/bundle_fe/smoke.py`: comprueba tus tablas gold (hay filas, no hay nulos en claves) y lanza una **excepción** si algo falla. Entry point `smoke` y job `smoke_test`.

✅ **Checkpoint:** `bundle run smoke_test -t cert` en verde, y en rojo si vacías la tabla.

### Paso 2. Acción compuesta (C8)

`.github/actions/setup-databricks-uv/action.yml`:
- `name`, `description`.
- Inputs `python-version` e `install-cli` (default `"true"`): los inputs de una acción son **strings**.
- Output `cache-hit` con `value` desde el step de setup-uv.
- `runs.using: composite`: setup-uv con caché, `uv sync` (cada `run` necesita **`shell:`**) y setup-cli condicionado a `install-cli`.

✅ **Checkpoint:** la usas con `uses: ./.github/actions/setup-databricks-uv` y ves los sub-steps. ¿Por qué hace falta el checkout antes?

### Paso 3. Workflow reutilizable (C7)

`.github/workflows/_deploy-bundle.yml`:
- `on: workflow_call` con inputs `target` (string, obligatorio), `run_smoke` (boolean) y `wheel_artifact` (string, default `wheel`).
- Output `smoke_status` que sube desde `jobs.deploy.outputs`.
- `permissions` mínimos + lo necesario para OIDC.
- Job `deploy`: `environment` = `target`, output `smoke_status` (default `skipped`), `env` de autenticación.
- Steps: checkout → acción compuesta → descargar wheel → validate → deploy → smoke condicional que escriba `status=passed` en `$GITHUB_OUTPUT`.

### Paso 4. Autenticación

- **Con OIDC (C9):** federation policy en el SP de cada entorno: issuer `https://token.actions.githubusercontent.com`, subject `repo:Mamacedo23/free_edition_repo:environment:<env>`. En el workflow: `DATABRICKS_AUTH_TYPE=github-oidc`, `DATABRICKS_HOST` y `DATABRICKS_CLIENT_ID` (como **variable**). El **llamador** concede `id-token: write`.
- **Sin OIDC (plan B):** secrets por environment de P2. Los secrets **no se heredan solos** en un reutilizable: ¿qué añades en el llamador?

### Paso 5. Orquestador `p3-release.yml`

- Triggers: PR y push a `main`, y `workflow_dispatch` con `promote_to_prod` (boolean).
- `permissions` del workflow: solo lectura; `id-token: write` **solo** en los jobs de deploy.
- `concurrency` por ref con `cancel-in-progress` **dinámico** (cancelar en PR, nunca en main).
- Job `ci`: checkout, acción compuesta **sin** CLI, ruff, pytest, build, versión como output y upload del wheel; expón también el `cache-hit`.
- `deploy-dev`, `deploy-cert`, `deploy-prod` llaman al reutilizable con `uses:` + `with:` (sin `runs-on` ni `steps`):
  - dev: nunca en PR;
  - cert: solo `main`, con `run_smoke: true`;
  - prod: `main` + cert `success` + `smoke_status == 'passed'` + (push **o** `promote_to_prod`).
- `summary`: siempre; versión, cache-hit, resultado de cada deploy y el smoke.

Al terminar, **desactiva** `p1-ci.yml` (Actions → workflow → *Disable*, o bórralo) para no desplegar dos veces en dev.

### Paso 6. Verificación final de P3

- [ ] PR: solo `ci`; deploys *skipped*; un segundo push cancela el run anterior.
- [ ] Push a `main`: grafo `deploy-cert / Deploy cert`; smoke solo en cert.
- [ ] Smoke de cert falla → `deploy-prod` *skipped*.
- [ ] Cert OK → `deploy-prod` en *Waiting for review*.
- [ ] (OIDC) Sin client secrets en GitHub y autentica; quita `id-token: write` del llamador y mira el error.
- [ ] Acción compuesta como sub-steps; "Instalar CLI" *skipped* en `ci`.
- [ ] Manual desde `main` con `promote_to_prod=false`: dev y cert sí, prod no.

### Preguntas de examen P3

1. ¿Puede un job con `uses:` tener `runs-on`? ¿Y `steps`?
2. ¿Se propaga el `env` del llamador al reutilizable?
3. ¿Puede el reutilizable **ampliar** los permisos del `GITHUB_TOKEN`?
4. Acción compuesta vs workflow reutilizable: 3 diferencias.
5. Claim `sub` del token OIDC con `environment: prod`, y sin environment.
6. Sintaxis para llamar a un reutilizable de **otro** repo.

---

## Bonus (tras P3)

Un trigger `schedule:` nocturno que llame a `_deploy-bundle.yml` con `run_smoke: true` sobre cert. Pistas: cron en UTC, solo corre desde la rama por defecto y GitHub puede retrasarlo en horas punta.

## Registro de progreso

| Proyecto | Paso actual | Bloqueos / dudas |
|---|---|---|
| P1 | Paso 1 (Paso 0 ✅ 2026-12-12) | Scope `bundle_fe_scope` pendiente en prod |
| P2 | — | |
| P3 | — | |
