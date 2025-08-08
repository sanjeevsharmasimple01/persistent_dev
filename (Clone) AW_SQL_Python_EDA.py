# Databricks notebook source
# MAGIC %md
# MAGIC # Exploring Adventureworks Sales Data with SQL  

# COMMAND ----------


spark.sql("DROP TABLE IF EXISTS awproducttable")
ram ram
sql = '''
CREATE TABLE awproducttable USING CSV OPTIONS (path "/Volumes/workspace/default/sanjeev/student.csv", header "true", inferSchema="true")
'''
spark.sql(sql)

# COMMAND ----------

spark.sql('DESCRIBE awproducttable').show()

# COMMAND ----------

spark.sql('SELECT ProductKey, ProductName, ReorderPoint FROM awproducttable limit 2').show()

# COMMAND ----------

# DBTITLE 1,Use SQL to Return a Spark Dataframe...
psdf_product = spark.sql('SELECT ProductKey, ProductName, ReorderPoint FROM awproducttable')

psdf_product.select('ProductName').filter('ReorderPoint < 800').show()

# COMMAND ----------

ppdf_product = psdf_product.toPandas()
type(ppdf_product)

# COMMAND ----------

# DBTITLE 1,Databricks Only
# MAGIC %sql select * from awproducttable limit 2

# COMMAND ----------

# MAGIC %md ### Use a magic when you use a language that is not the default.

# COMMAND ----------

spark.sql('SHOW TABLES').show()

# COMMAND ----------

# MAGIC %md ## Load more tables...

# COMMAND ----------

# MAGIC %md #### Beware of lazy evaluation...

# COMMAND ----------


spark.sql("DROP TABLE IF EXISTS AWCustomer")

sql = '''
CREATE TABLE AWCustomer USING CSV OPTIONS (path "FileStore/tables/AWCustomer.csv", header "true", inferSchema="true")
'''

spark.sql(sql)

spark.sql('SELECT COUNT(*) FROM AWCustomer').show()

# COMMAND ----------

# DBTITLE 1,Defining your own schema...

spark.sql("DROP TABLE IF EXISTS AWProductSubCategory")
# ProductSubcategoryKey,ProductCategory,ProductSubcategoryName

sql = '''
CREATE TABLE AWProductSubCategory (ProductSubcategoryKey int, ProductCategory string, ProductSubcategoryName string) 
USING CSV OPTIONS (path "FileStore/tables/AWProductSubcategory.csv", header "true", inferSchema="false")
'''

spark.sql(sql)

spark.sql('SELECT "AWProductSubCategory", COUNT(*) FROM AWProductSubCategory').show()

# COMMAND ----------

# MAGIC %fs ls FileStore/tables/

# COMMAND ----------


spark.sql("DROP TABLE IF EXISTS AWInternetSales")

sql = '''
CREATE TABLE AWInternetSales USING CSV OPTIONS (path "FileStore/tables/AWInternetSales.csv", header "true", inferSchema="true")
'''

spark.sql(sql)

spark.sql('SELECT "AWInternetSales", COUNT(*) as TableCount FROM AWInternetSales').show()

# COMMAND ----------

spark.sql('DESCRIBE AWInternetSales').show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Query:
# MAGIC
# MAGIC - ProductCategoryKey from dimproductcategory
# MAGIC - ProductSubcategoryKey from dimproductsubcategory
# MAGIC - ProductKey from dimproduct
# MAGIC - EnglishProductCategoryName renamed as Category from dimproductcategory
# MAGIC - EnglishProductSubcategoryName renamed as Subcategory from improductsubcategory
# MAGIC - ModelName as Model from dimproduct

# COMMAND ----------

# MAGIC %fs ls /FileStore/tables

# COMMAND ----------

sql = '''
CREATE OR REPLACE VIEW vproductinfo as 
SELECT p.ProductKey, s.ProductSubcategoryKey, 
       ProductCategory as Category, 
       ProductSubcategoryName as Subcategory, ModelName as Model
FROM       awproduct                                      p
INNER JOIN awproductsubcategory                           s
ON (p.ProductSubcategoryKey = s.ProductSubcategoryKey)
WHERE p.Status = 'Current' OR p.Status = 'NULL' 
'''

spark.sql('SELECT * FROM vproductinfo').show(3)

# COMMAND ----------

# MAGIC %md ## Create a SQL view named vsalesinfo that contains the followig data.
# MAGIC - SalesAmount from factinternetsales
# MAGIC - All the columns from vproductinfo (the view we created earlier)
# MAGIC - from dimcustomer, get EnglishEductionLevel renamed as Education
# MAGIC - from dimcustomer, get Gender
# MAGIC - from dimcustomer, get YearlyIncome as Salary
# MAGIC - from dimcustomer, if the customer has any children (NumberChildrenAtHome > 0), set to 'Y', else set to 'N' and call this column 'HasChildren'
# MAGIC - from dimcustomer, get HomeOwnerFlag as HomeOwner
# MAGIC - from dimcustomer, AgeBand as 
# MAGIC ``` 
# MAGIC CASE  WHEN age < 18 then 'Minor'
# MAGIC                        WHEN age between 19 and 29 then 'Young'
# MAGIC                        WHEN age between 30 and 39 then 'Middle'
# MAGIC                        WHEN age between 40 and 49 then 'Late Middle'
# MAGIC                        WHEN age > 50 then 'Golden'
# MAGIC                        ELSE 'Other' END as AgeBand"
# MAGIC ```

# COMMAND ----------


sql = '''
CREATE OR REPLACE VIEW vcustomer as
SELECT CustomerKey, GeographyKey, Gender,  YearlyIncome, BirthDate, TotalChildren,
       NumberChildrenAtHome, EnglishEducation as Education, HouseOwnerFlag, 
       NumberCarsOwned, DateFirstPurchase, EnglishOccupation as Occupation, 
       CommuteDistance, int((DATEDIFF(CURRENT_DATE, birthdate))/365) as Age 
FROM awcustomer
'''

spark.sql('select * from vcustomer limit 5').show(3)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE awinternetsales

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE dimdate

# COMMAND ----------

sql = '''
CREATE OR REPLACE VIEW vsalesinfo as 
SELECT  OrderDateKey, DueDateKey, s.CustomerKey, PromotionKey, SalesTerritoryKey,
        SalesAmount, vp.*, Gender, YearlyIncome as Salary, OrderQuantity, DiscountAmount, TotalProductCost, TaxAmt, 
        CASE WHEN NumberChildrenAtHome > 0 THEN 'Y' ELSE 'N' END as HasChildren, HouseOwnerFlag as HomeOwner, 
        CASE WHEN Age < 18 THEN 'Minor' WHEN Age BETWEEN 19 AND 29 THEN 'Young' WHEN Age BETWEEN 30 AND 39 THEN 'Middle' 
        WHEN Age BETWEEN 40 AND 49 THEN 'Late Middle' WHEN Age > 50 THEN 'Golden' ELSE 'Other' END as AgeBand, 
        vc.Education, vc.NumberCarsOwned, vc.CommuteDistance,
        d.FiscalYear, d.FiscalQuarter, d.EnglishMonthName as Month, MonthNumberOfYear, d.CalendarYear
FROM awinternetsales                 s
INNER JOIN vcustomer                 vc
ON (s.CustomerKey = vc.CustomerKey)
INNER JOIN vproductinfo              vp
ON (s.ProductKey = vp.ProductKey)
INNER JOIN dimdate                    d
ON (s.OrderDateKey = d.DateKey)

'''

spark.sql(sql)

display(spark.sql('select * from vsalesinfo limit 5'))  #  display() is a Databricks only function!!!

# COMMAND ----------

spark.sql('DESCRIBE TABLE vsalesinfo').show()

# COMMAND ----------

# DBTITLE 1,Do an aggregation query...
sql = '''
SELECT Category, Gender, CAST(sum(SalesAmount) as int) as TotalSales
FROM vsalesinfo
GROUP BY Category, Gender
ORDER BY sum(SalesAmount) desc
'''

spark.sql(sql).show()

# COMMAND ----------

ppdf_salesbygender = spark.sql(sql).toPandas()
type(ppdf_salesbygender)

# COMMAND ----------

ppdf_salesbygender.head()

# COMMAND ----------

# DBTITLE 1,Use local pandas dataframe to do plots....
import matplotlib.pyplot as plt
import pandas as pd

ppdf_salesbygender.groupby(['Category','Gender']).size().unstack().plot(kind='bar',stacked=True)
plt.show()

# COMMAND ----------

# MAGIC %md ## Databricks only features used to demonstrate SQL

# COMMAND ----------

# DBTITLE 1,How many years of complete sales data do we have?
# MAGIC %sql
# MAGIC WITH cte_check_months as
# MAGIC (
# MAGIC SELECT FiscalYear, MonthNumberOfYear, COUNT(*) as NumSales
# MAGIC FROM vsalesinfo
# MAGIC GROUP BY  FiscalYear, MonthNumberOfYear
# MAGIC ORDER BY  FiscalYear, MonthNumberOfYear
# MAGIC )
# MAGIC
# MAGIC SELECT FiscalYear, COUNT(*) as Count, SUM(NumSales)
# MAGIC FROM cte_check_months
# MAGIC GROUP BY FiscalYear
# MAGIC ORDER BY FiscalYear

# COMMAND ----------

# DBTITLE 1,You can use SQL aggregate functions
# MAGIC %sql
# MAGIC SELECT Education, Category, SUM(SalesAmount) as TotalSales, AVG(SalesAmount) as AverageSales
# MAGIC FROM vsalesinfo
# MAGIC GROUP BY Category, Education 

# COMMAND ----------

# MAGIC %sql
# MAGIC with cte_countrycodes as
# MAGIC (
# MAGIC SELECT salesterritorykey,
# MAGIC        CASE SalesTerritoryCountry WHEN 'United States' THEN 'USA' WHEN 'United Kingdom' THEN 'GBR' WHEN 'Canada' THEN 'CAN' 
# MAGIC        WHEN 'France' THEN 'FRA' WHEN 'Australia' THEN 'AUS' WHEN 'Germany' THEN 'DEU' ELSE 'NA' END as CountryCD
# MAGIC from awsalesterritory t
# MAGIC )
# MAGIC
# MAGIC SELECT CountryCD, SalesAmount
# MAGIC FROM vsalesinfo       s
# MAGIC JOIN cte_countrycodes t
# MAGIC ON (s.salesterritorykey = t.salesterritorykey)
# MAGIC WHERE CountryCD <> "NA"
