# 换成你第 1 步找到的地址（多个地址先填第一个，末尾不带 /）
ATLAS_URL="http://<你的Atlas主机>:<端口>"

# 1. 测 Kerberos SPNEGO 拉取 hive_table（只取 3 条）
curl -i -L --negotiate -u : \
  "${ATLAS_URL}/api/atlas/v2/search/basic?typeName=hive_table&excludeDeletedEntities=true&limit=3" | head -c 1200
echo -e "\n---"

# 2. 顺便看下集群里有没有自动采集 hive_process 血缘（只取 2 条）
curl -s -L --negotiate -u : \
  "${ATLAS_URL}/api/atlas/v2/search/basic?typeName=hive_process&excludeDeletedEntities=true&limit=2" | head -c 800
echo -e "\n---"

# 3. 检查 CML Python 环境里已装的库
python3 -c '
for pkg in ["cml.data_v1", "impala", "pyhive", "pyspark", "requests", "requests_kerberos", "gssapi"]:
    try:
        __import__(pkg); print("OK:", pkg)
    except Exception:
        print("NO:", pkg)
'
