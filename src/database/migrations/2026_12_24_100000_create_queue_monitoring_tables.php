<?php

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
        Schema::create('queue_workers', function (Blueprint $table) {
            $table->string('id', 100)->primary();
            $table->string('connection', 100)->index();
            $table->text('details');
            $table->unsignedInteger('last_seen_at');
        });

        Schema::create('queue_controls', function (Blueprint $table) {
            $table->id();
            $table->string('connection', 100);
            $table->string('name');
            $table->bigInteger('value')->default(0);
            $table->unique(['connection', 'name']);
        });
    }

    /**
     * Reverse the migrations
     *
     * @return void
     */
    public function down(): void
    {
        Schema::dropIfExists('queue_workers');
        Schema::dropIfExists('queue_controls');
    }
};
