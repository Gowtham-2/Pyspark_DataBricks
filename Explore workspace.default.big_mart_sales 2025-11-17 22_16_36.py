# Databricks notebook source
# MAGIC %md
# MAGIC ###Reading JSON Data

# COMMAND ----------

# Reading JSON data from the specified path  
# \ represents the code is continued on the next line
df_json = spark.read.format('json').option('inferSchema', True)\
    .option('header', True)\
    .option('multiline', False)\
    .load('/Volumes/workspace/default/volume1/drivers.json')

df_json.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading

# COMMAND ----------

df=spark.read.format('csv').option('inferSchema',True).option('header',True).load('/Volumes/workspace/default/volume1/BigMart Sales.csv')
df.show()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DDL SCHEMA

# COMMAND ----------

df.printSchema()

# COMMAND ----------

my_ddl_schema='''
          Item_Identifier STRING,
          Item_Weight STRING,
          Item_Fat_Content STRING,
          Item_Visibility DOUBLE,
          Item_Type STRING,
          Item_MRP DOUBLE,
          Outlet_Identifier STRING,
          Outlet_Establishment_Year INTEGER,
          Outlet_Size STRING,
          Outlet_Location_Type STRING,
          Outlet_Type STRING,
          Item_Outlet_Sales DOUBLE
'''

# COMMAND ----------

df=spark.read.format('csv')\
              .schema(my_ddl_schema)\
              .option('header',True)\
              .load('/Volumes/workspace/default/volume1/BigMart Sales.csv')



# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### StructType() Schema

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

my_struct_schema=StructType([
                                StructField('Item_Identifier', StringType(), True),
                                StructField('Item_Weight', StringType(), True),
                                StructField('Item_Fat_Content', StringType(),True),
                                StructField('Item_Visibility', StringType(),True),
                                StructField('Item_Type', StringType(),True),
                                StructField('Item_MRP', StringType(),True),
                                StructField('Outlet_Identifier', StringType(),True),
                                StructField('Outlet_Establishment_Year', IntegerType(),True),
                                StructField('Outlet_Size', StringType(),True),
                                StructField('Outlet_Location_Type', StringType(),True),
                                StructField('Outlet_Type', StringType(),True),
                                StructField('Item_Outlet_Sales', StringType(),True)  
])

# COMMAND ----------

df=spark.read.format('csv')\
                    .option('header','true')\
                    .schema(my_struct_schema)\
                    .load('/Volumes/workspace/default/volume1/BigMart Sales.csv')


# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Select

# COMMAND ----------

df_select = df.select(col('Item_Identifier'),col('Item_Weight'),col('Item_Fat_Content'))
df_select.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Alias

# COMMAND ----------

df.select(col('Item_Identifier').alias('Item_ID')).display()

# COMMAND ----------

df=spark.read.format('csv').option('inferSchema',True).option('header',True).load('/Volumes/workspace/default/volume1/BigMart Sales.csv')
df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### FILTER

# COMMAND ----------

# MAGIC %md
# MAGIC Secnario 1

# COMMAND ----------

df.filter(col('Item_Fat_Content') == 'Regular').display()

# COMMAND ----------

# MAGIC %md
# MAGIC Secnario 2

# COMMAND ----------

df.filter((col('Item_Type') == 'Soft Drinks') & (col('Item_Weight') < 10)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Secnario 3

# COMMAND ----------

df.filter((col('Outlet_Size').isNull()) & (col('Outlet_Location_Type').isin(['Tier 1','Tier2']))).display()

# COMMAND ----------

df.filter((col('Item_Type') == 'Soft Drinks') | (col('Item_Weight') < 10)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### withColumnRenamed

# COMMAND ----------

df.withColumnRenamed('Item_weight','Item_Wt').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### withColumn

# COMMAND ----------

# MAGIC %md
# MAGIC Secnario 1

# COMMAND ----------

df=df.withColumn('Flag',lit("new"))
df.display()

# COMMAND ----------

df=df.withColumn('multiply',col('Item_Weight')*col('Item_MRP'))
df.display()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Secnario 2

# COMMAND ----------

df.withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),"Regular","Reg")) \
  .withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),"Low Fat","LF")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Type Casting

# COMMAND ----------

df=df.withColumn('Item_Weight',col('Item_Weight').cast(StringType()))

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Sort

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-1

# COMMAND ----------

df.sort(col('Item_Weight').desc()).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

#by default sort function sorts data in ascending order
df.sort(col('Item_Weight').asc()).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-3

# COMMAND ----------

df.sort(['Item_weight','Item_Visibility'],ascending=[0,0]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-4

# COMMAND ----------

df.sort(['Item_Weight','Item_Visibility'],ascending=[0,1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Limit

# COMMAND ----------

df.limit(15).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DROP

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-1

# COMMAND ----------

df.drop('Item_Visibility').display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

df.drop('Item_Visibility','Item_Type').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drop Duplicates

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-1

# COMMAND ----------

df.dropDuplicates().display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

df.dropDuplicates(subset=['Item_Type']).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###UNION AND UNIONBYNAME

# COMMAND ----------

# MAGIC %md
# MAGIC Preparing Dataframes

# COMMAND ----------

dt1=[('1','Sai'),
     ('2','Venkat')]
schema1='id STRING,name STRING'

df1=spark.createDataFrame(dt1,schema1)

dt2=[('3','Hemanth'),
     ('4','Jay')]
schema2='id STRING, name STRING'

df2=spark.createDataFrame(dt2,schema2)

# COMMAND ----------

df1.display()

# COMMAND ----------

df2.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###UNION

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

dt1=[('Sai','1'),
     ('Venkat','2')]
schema1='name STRING,id STRING'

df1=spark.createDataFrame(dt1,schema1)
df1.display()

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###UNIONBYNAME 

# COMMAND ----------

df1.unionByName(df2).display()

# COMMAND ----------

df2.unionByName(df1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###STRING FUNCTIONS

# COMMAND ----------

# MAGIC %md
# MAGIC initcap()

# COMMAND ----------

from pyspark.sql.functions import *
df.select(initcap('Item_Type').alias('Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC lower()

# COMMAND ----------

df.select(lower('Item_Type').alias('Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC upper

# COMMAND ----------

df.select(upper('Item_Type').alias('Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DATE FUNCTIONS

# COMMAND ----------

# MAGIC %md
# MAGIC current_date()

# COMMAND ----------

df=df.withColumn('curr_date',current_date())
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC date_add()

# COMMAND ----------

df=df.withColumn('week_after',date_add('curr_date',7))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC date_sub()

# COMMAND ----------

df=df.withColumn('week_before',date_sub('curr_date',7))
df.display()

# COMMAND ----------

df=df.drop('week_before2')
df=df.withColumn('week_before',date_add('curr_date',-7))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC datediff()

# COMMAND ----------

df=df.withColumn('datedifference',datediff('week_after','curr_date'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC date_format()

# COMMAND ----------

df=df.withColumn('week_before',date_format('week_before','dd-MM-yyyy'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###dropping null values

# COMMAND ----------

# MAGIC %md
# MAGIC dropna('all)

# COMMAND ----------

df.dropna('all').display()

# COMMAND ----------

# MAGIC %md
# MAGIC dropna('any')

# COMMAND ----------

df.dropna('any').display()

# COMMAND ----------

# MAGIC %md
# MAGIC dropna(subset=[''])

# COMMAND ----------

df.dropna(subset=['Outlet_Size']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC fillna()

# COMMAND ----------

#replaces only string values as we are passing string
df.fillna('Not Available').display()

# COMMAND ----------

df.fillna(0).display()

# COMMAND ----------

# MAGIC %md
# MAGIC fillna(subset=[''])

# COMMAND ----------

df.fillna('Not Available',subset=['Outlet_Size']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### SPLIT AND INDEXING

# COMMAND ----------

# MAGIC %md
# MAGIC SPLIT

# COMMAND ----------

from pyspark.sql.functions import split
df.withColumn('Outlet_Type',split('Outlet_Type',' ')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Indexing

# COMMAND ----------

df.withColumn('Outlet_Type',split('Outlet_Type',' ')[1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC explode

# COMMAND ----------

df_exp=df.withColumn('Outlet_Type',split('Outlet_Type',' '))
df_exp.display()

# COMMAND ----------

from pyspark.sql.functions import explode
df_exp.withColumn('Outlet_Type',explode('Outlet_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC array_contains()

# COMMAND ----------

from pyspark.sql.functions import array_contains
df_exp.withColumn('Type1_flag',array_contains('Outlet_Type','Type1')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###GroupBy

# COMMAND ----------

from pyspark.sql.functions import sum
df.groupBy('Item_Type').agg(sum('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

from pyspark.sql.functions import avg
df.groupBy('Item_Type').agg(avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-3

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP').alias('Total_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-4

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP'),avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### collect_list()

# COMMAND ----------

dt1=[('user1','book1'),
     ('user1','book2'),
     ('user2','book1'),
     ('user2','book2'),
     ('user3','book1')]
schema='name STRING,book STRING'
df_book=spark.createDataFrame(dt1,schema)
df_book.display()

# COMMAND ----------

df_book.groupBy('name').agg(collect_list('book').alias('books_list')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### pivot()

# COMMAND ----------

df.groupBy('Item_Type').pivot('Outlet_Size').agg(avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### when-otherwise

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-1

# COMMAND ----------

df=df.withColumn('veg_flag',when(col('Item_Type')=='Meat','Non-Veg').otherwise('Veg'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

from pyspark.sql.functions import col,when
df=df.withColumn('veg_exp_flag',when(((col('veg_flag')=='Veg') & (col('Item_MRP')<100)),'Veg_Inexpensive') \
                                .when(((col('veg_flag')=='Veg') & (col('Item_MRP')>100)),'Veg_Inexpensive') \
                                .otherwise('Non-Veg'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###JOINS

# COMMAND ----------

dataj1 = [('1','gaur','d01'),
          ('2','kit','d02'),
          ('3','sam','d03'),
          ('4','tim','d03'),
          ('5','aman','d05'),
          ('6','nad','d06')] 

schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING' 

df1 = spark.createDataFrame(dataj1,schemaj1)

dataj2 = [('d01','HR'),
          ('d02','Marketing'),
          ('d03','Accounts'),
          ('d04','IT'),
          ('d05','Finance')]

schemaj2 = 'dept_id STRING, department STRING'

df2 = spark.createDataFrame(dataj2,schemaj2)


# COMMAND ----------

df1.display()


# COMMAND ----------

df2.display()     

# COMMAND ----------

# MAGIC %md
# MAGIC inner join

# COMMAND ----------

#here we have to mention the dataframe name also in the second parameter when the names are equal in both the dataframes
df1.join(df2,df1['dept_id']==df2['dept_id'],'inner').display()

# COMMAND ----------

# MAGIC %md
# MAGIC left join

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'left').display()

# COMMAND ----------

# MAGIC %md
# MAGIC right join

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'right').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### anti join

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-1

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'anti').display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario-2

# COMMAND ----------

df2.join(df1,df1['dept_id']==df2['dept_id'],'anti').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Window functions

# COMMAND ----------

# MAGIC %md
# MAGIC row_number()

# COMMAND ----------

df.display()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col
df.withColumn('row_col',row_number().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

#descing order row_number()
df.withColumn('row_col',row_number().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC rank()

# COMMAND ----------

from pyspark.sql.functions import rank
#ascending order
df.withColumn('rank',rank().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

df.withColumn('rank',rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC desnse_rank()

# COMMAND ----------

from pyspark.sql.functions import dense_rank
df.withColumn('dense_rank',dense_rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

from pyspark.sql.functions import sum
from pyspark.sql import Window
df.withColumn('cum_sum',sum('Item_MRP').over(Window.orderBy('Item_Type'))).display()

# COMMAND ----------

df.withColumn('cum_sum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.currentRow))).display()

# COMMAND ----------

df.withColumn('total_sum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.unboundedFollowing))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### USER DEFINED FUNCTIONS

# COMMAND ----------

#### STEP-1

# COMMAND ----------

def my_func(x):
  return x*x

# COMMAND ----------

# MAGIC %md
# MAGIC #### STEP-2

# COMMAND ----------

my_udf=udf(my_func)

# COMMAND ----------

df.withColumn('mynewcol',my_udf('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATA WRITING

# COMMAND ----------

# MAGIC %md
# MAGIC #### CSV

# COMMAND ----------

df.write.format('csv').save('/Volumes/workspace/default/volume1/Sales.csv')

# COMMAND ----------

# MAGIC %md
# MAGIC #### append mode

# COMMAND ----------

df.write.format('csv')\
  .mode('append')\
    .save('/Volumes/workspace/default/volume1/Sales.csv')

# COMMAND ----------

df.write.format('csv')\
  .mode('append')\
    .option('path','/Volumes/workspace/default/volume1/Sales.csv')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### overwrite

# COMMAND ----------

df.write.format('csv')\
  .mode('overwrite')\
    .option('path','/Volumes/workspace/default/volume1/Sales.csv')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### error

# COMMAND ----------

#it will gives error if the file exists already in the location
df.write.format('csv')\
  .mode('error')\
    .option('path','/Volumes/workspace/default/volume1/Sales.csv')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### ignore

# COMMAND ----------

df.write.format('csv')\
  .mode('ignore')\
    .option('path','/Volumes/workspace/default/volume1/Sales.csv')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### parquet

# COMMAND ----------

df.write.format('parquet')\
  .mode('overwrite')\
    .option('path','/Volumes/workspace/default/volume1/Sales.csv')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### TABLE

# COMMAND ----------

df.write.format('delta')\
  .mode('overwrite')\
    .saveAsTable('my_table')

# COMMAND ----------

# MAGIC %md
# MAGIC ### SPARK SQL

# COMMAND ----------

# MAGIC %md
# MAGIC #### creating view

# COMMAND ----------

df.createTempView('my_view')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from my_view where Item_Fat_Content='Low Fat'

# COMMAND ----------

# MAGIC %md
# MAGIC converting the sql query to dataframe

# COMMAND ----------

df_sql=spark.sql("select * from my_view where Item_Fat_Content='Low Fat'")
df_sql.display()