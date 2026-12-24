<?php

namespace Doppar\Queue\Tests\Mock\Commands;

use Doppar\Queue\Commands\QueuePauseCommand;

class SpyPauseCommand extends QueuePauseCommand
{
    use SpiesOnConsole;
}
