<?php

use Phaseolies\Support\Facades\DB;
use Phaseolies\Support\Facades\Schema;
use Phaseolies\Database\Migration\Migration;
use Phaseolies\Database\Migration\Blueprint;

return new class extends Migration
{
    /**
     * Run the migrations
     *
     * @return void
     */
    public function up(): void
    {
        if (Schema::hasTable('queue_jobs')) {
            DB::execute('CREATE INDEX queue_jobs_claim_index ON queue_jobs (queue, priority DESC, id)');
        }
    }

    /**
     * Reverse the migrations
     *
     * @return void
     */
    public function down(): void
    {
        if (Schema::hasTable('queue_jobs')) {
            Schema::table('queue_jobs', function (Blueprint $table) {
                $table->dropIndex('queue_jobs_claim_index');
            });
        }
    }
};
