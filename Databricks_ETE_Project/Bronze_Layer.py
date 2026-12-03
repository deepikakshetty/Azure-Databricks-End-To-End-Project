###**Dynamic Capabilities**###
dbutils.widgets.text("file_name","")

p_file_name = dbutils.widgets.get("file_name")

###**Data Reading**###
df = spark.readStream.format("cloudFiles").option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation",f"abfss://bronze@databricksete.dfs.core.windows.net/checkpoint_{p_file_name}")\
            .load(f"abfss://source@databricksete.dfs.core.windows.net/"{p_file_name})


###**Data Writing**###
df.writeStream.format("parquet").outputMode("append").option("checkpointLocation",f"abfss://bronze@databricksete.dfs.core.windows.net/checkpoint_{p_file_name}")\
        .option("path",f"abfss://bronze@databricksete.dfs.core.windows.net/{p_file_name}").trigger(once=True).start()
