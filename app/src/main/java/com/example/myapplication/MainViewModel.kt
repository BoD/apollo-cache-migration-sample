package com.example.myapplication

import android.app.Application
import android.database.AbstractWindowedCursor
import android.database.CursorWindow
import android.os.Build
import android.util.Log
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.application
import androidx.lifecycle.viewModelScope
import androidx.sqlite.db.SupportSQLiteDatabase
import androidx.sqlite.db.SupportSQLiteOpenHelper
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import com.apollographql.apollo.annotations.ApolloInternal
import com.apollographql.apollo.cache.normalized.api.internal.JsonRecordSerializer
import com.apollographql.cache.normalized.CacheManager
import com.apollographql.cache.normalized.api.CacheHeaders
import com.apollographql.cache.normalized.api.CacheKey
import com.apollographql.cache.normalized.api.DefaultCacheKeyGenerator
import com.apollographql.cache.normalized.api.DefaultCacheResolver
import com.apollographql.cache.normalized.api.DefaultRecordMerger
import com.apollographql.cache.normalized.api.Record
import com.apollographql.cache.normalized.api.RecordValue
import com.apollographql.cache.normalized.sql.SqlNormalizedCacheFactory
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.chunked
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import com.apollographql.apollo.cache.normalized.api.CacheKey as LegacyCacheKey
import com.apollographql.apollo.cache.normalized.api.Record as LegacyRecord
import com.apollographql.apollo.cache.normalized.api.RecordValue as LegacyRecordValue

class MainViewModel(application: Application) : AndroidViewModel(application) {
  fun startMigration() {
    viewModelScope.launch {
      withContext(Dispatchers.IO) {
        migrate()
      }
    }
  }

  private suspend fun migrate() {
    copyLegacyDb()

    val legacyDb = FrameworkSQLiteOpenHelperFactory().create(
      SupportSQLiteOpenHelper.Configuration.builder(application)
        .callback(object : SupportSQLiteOpenHelper.Callback(1) {
          override fun onCreate(db: SupportSQLiteDatabase) {}
          override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {}
        })
        .name("legacy.db")
        .build()
    ).readableDatabase

    val cacheManager = CacheManager(
      SqlNormalizedCacheFactory(name = "modern.db"),
      cacheKeyGenerator = DefaultCacheKeyGenerator,
      cacheResolver = DefaultCacheResolver
    ).also { it.clearAll() }

    logd("Starting migration")
    val time = System.currentTimeMillis()
    cacheManager.migrateFrom(legacyDb)
    logd("Migration completed in ${System.currentTimeMillis() - time} ms")
    cacheManager.accessCache { it.close() }
    legacyDb.close()
  }

  private fun copyLegacyDb() {
    val legacyDbFile = application.getDatabasePath("legacy.db")
    if (!legacyDbFile.exists()) {
      logd("Copy db from assets to databases dir")
      application.assets.open("pipe-apollo.db").use { input ->
        legacyDbFile.also { output ->
          val outputStream = output.outputStream()
          input.copyTo(outputStream)
          outputStream.flush()
          outputStream.close()
        }
      }
      logd("Finished copying db")
    }
  }
}

private suspend fun CacheManager.migrateFrom(legacyDatabase: SupportSQLiteDatabase) {
  accessCache { cache ->
    @OptIn(ExperimentalCoroutinesApi::class)
    legacyDatabase.allRecordsFlow(50).chunked(50).collect { legacyRecords ->
      cache.merge(
        records = legacyRecords.map { it.toRecord() },
        cacheHeaders = CacheHeaders.NONE,
        recordMerger = DefaultRecordMerger,
      )
    }
  }
}

private fun SupportSQLiteDatabase.allRecordsFlow(pageSize: Int): Flow<LegacyRecord> {
  return flow {
    var pageIndex = 0
    while (true) {
      val records = getRecordPage(pageSize = pageSize, pageIndex = pageIndex)
      for (record in records) {
        emit(record)
      }
      if (records.size < pageSize) {
        break
      }
      pageIndex++
    }
  }
}

private suspend fun SupportSQLiteDatabase.getRecordPage(pageSize: Int, pageIndex: Int): List<LegacyRecord> {
  val cursor = query("SELECT key, record FROM records LIMIT $pageSize OFFSET ${pageSize * pageIndex};", emptyArray())
    .apply {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P && this is AbstractWindowedCursor) {
        window = CursorWindow(null, 4 * 1024 * 1024)
      }
    }
  val records = mutableListOf<LegacyRecord>()
  while (cursor.moveToNext()) {
    val key = cursor.getString(0)!!
    val recordJson = cursor.getString(1)!!

    @OptIn(ApolloInternal::class)
    val record = JsonRecordSerializer.deserialize(key, recordJson)
    records += record
  }
  cursor.close()
  return records
}

private fun LegacyRecord.toRecord(): Record = Record(
  key = CacheKey(key),
  fields = fields.mapValues { (_, value) -> value.toRecordValue() },
  mutationId = mutationId
)

private fun LegacyRecordValue.toRecordValue(): RecordValue = when (this) {
  is Map<*, *> -> mapValues { (_, value) -> value.toRecordValue() }
  is List<*> -> map { it.toRecordValue() }
  is LegacyCacheKey -> CacheKey(key)
  else -> this
}

private fun logd(message: String) {
  Log.w("XXX", "XXX " + message)
}
